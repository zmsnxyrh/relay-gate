package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.InstanceIdentity;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.relay.AgentClient;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 主队列消费者：虚拟线程 per-bot 消费循环，
 * 投递成功才 XACK + XDEL（XACK 只清 PEL 不删条目，不删则 XLEN/高水位/积压告警全失真，v2.3 A2）；
 * 失败按 1s/2s/4s 钉死退避重试，耗尽进 per-bot 死信 stream；崩溃接管走 XCLAIM（min-idle 45s）。
 *
 * <p><b>分片并行投递（容量修复①，2026-11-20）</b>：串行域统一 (botKey, chatId)——
 * 每轮 XREADGROUP 后按路由键（chatId；单聊 chatId 空串落 userId）入「每片持久 FIFO 队列」，
 * 由有界共享执行器（{@code relay.queue.deliver-concurrency-per-bot}，0=回退读循环 inline 串行）
 * 消化：片间并行、片内按入队顺序严格串行（含片内 inline 阻塞重试，deliverWithBackoff 原样）。
 * 读循环不等待分片（禁批间 join：单个慢 chatId 最坏 37s 退避不得堵死 bot 读循环）。
 * XCLAIM 接管消息与主循环新消息共用同片 FIFO——旧消息与新消息同片互斥、按入队顺序投出。
 * 旧串行结构天花板 ≈ 1/RTT（S1 实测 LAN ~9.5ms → ~104 msg/s，200/s 积压结构性成因）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StreamConsumer {

    /** 消费组名（每 bot 主队列一组） */
    static final String GROUP = "relay-cg";

    /** 死信条目字段：消息全文 */
    static final String FIELD_PAYLOAD = "payload";

    /** 死信条目字段：失败原因 */
    static final String FIELD_FAIL_REASON = "fail_reason";

    /** 死信条目字段：已重试次数 */
    static final String FIELD_RETRY_COUNT = "retry_count";

    /** 单轮读取条数（分片并行配套调大：批大小不再钳制并行度——旧 10 条/批在串行下即吞吐上限，容量修复①） */
    static final int READ_COUNT = 100;   // 包可见：ShardTest 分页用例引用（cf153e1 缺陷单修复）

    /** 读取阻塞时长（须 < spring.data.redis.timeout=2s 命令超时，否则空闲阻塞读必然超时刷屏；
     *  1s 留 1s margin，空转 round-trip 每秒一次 LAN 上无压力） */
    private static final Duration READ_BLOCK = Duration.ofSeconds(1);

    /** XACK+XDEL 原子化 Lua：两步间崩溃会残留「已 ACK 未删」条目，XLEN/高水位计量失真 */
    static final String ACK_DEL_LUA = """
            redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
            redis.call('XDEL', KEYS[1], ARGV[2])
            return 1
            """;

    /** XACK+XDEL 脚本 */
    private final DefaultRedisScript<Long> ackDelScript = new DefaultRedisScript<>(ACK_DEL_LUA, Long.class);

    /** 优雅停机最长等待（与 server.shutdown 30s 联动留余量） */
    private static final long DRAIN_TIMEOUT_SECONDS = 25;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 配置 */
    private final com.relaygate.config.RelayProperties relayProperties;

    /** bot 配置注册中心 */
    private final com.relaygate.config.BotConfigRegistry botConfigRegistry;

    /** agent 投递客户端 */
    private final AgentClient agentClient;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** 实例标识（消费者名后缀） */
    private final InstanceIdentity identity;

    /** 运行中的 bot 消费循环（botKey → 循环句柄）。包可见：单测经 reconcile() 拿句柄断言 XCLAIM 过滤 */
    final Map<String, BotLoop> loops = new ConcurrentHashMap<>();

    /** 停机标志 */
    private volatile boolean shuttingDown = false;

    /**
     * 消费循环 reconcile：启动新增 bot、停止下线 bot（bot 配置 30s 热刷新联动）。
     */
    @Scheduled(fixedDelay = 5000, scheduler = com.relaygate.config.SchedulingDomains.QUEUE)
    public void reconcile() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.QUEUE_RECONCILE);
        if (shuttingDown) {
            return;
        }
        var enabled = botConfigRegistry.enabledBots();
        for (String key : loops.keySet()) {
            if (enabled.stream().noneMatch(b -> b.botKey().equals(key))) {
                loops.remove(key).stop();
            }
        }
        for (BotRuntimeConfig bot : enabled) {
            loops.computeIfAbsent(bot.botKey(), k -> startLoop(bot.botKey()));
        }
    }

    /** 优雅停机：停读 → 等 in-flight 消化（超时兜底） */
    @PreDestroy
    public void shutdown() {
        shuttingDown = true;
        loops.values().forEach(BotLoop::stop);
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(DRAIN_TIMEOUT_SECONDS);
        for (BotLoop loop : loops.values()) {
            loop.awaitDrain(deadline);
        }
        log.info("消费循环已停止（in-flight 已消化或超时）");
    }

    private BotLoop startLoop(String botKey) {
        BotLoop loop = new BotLoop(botKey, identity.id());
        ensureGroup(botKey);
        Thread.ofVirtual().name("consumer-" + botKey).start(loop);
        log.info("bot={} 消费循环已启动 consumer={}", botKey, loop.consumerName);
        return loop;
    }

    /** XGROUP CREATE（BUSYGROUP 幂等） */
    private void ensureGroup(String botKey) {
        try {
            redisTemplate.opsForStream().createGroup(RedisKeys.mainStream(botKey), ReadOffset.from("0"), GROUP);
        } catch (Exception e) {
            // Lettuce/Spring 会把原始错误包进 cause（外层常为 "Error in execution"），须遍历链判 BUSYGROUP
            if (!isBusyGroup(e)) {
                log.warn("消费组创建检查失败 botKey={}: {}", botKey, e.getMessage());
            }
        }
    }

    /** 异常 cause 链上是否为 BUSYGROUP（组已存在，幂等通过） */
    static boolean isBusyGroup(Throwable e) {
        Throwable t = e;
        while (t != null) {
            if (String.valueOf(t.getMessage()).contains("BUSYGROUP")) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    /** 在途僵尸年龄上限（P4 ⑤ 候选 B）：登记超龄且不在片 FIFO 视为僵尸可认领——2×37s（37s=单条投递最坏持有，v2.3 B2 数学） */
    static final long INFLIGHT_ZOMBIE_MS = 74_000;

    /**
     * XCLAIM 回收：空闲超阈值的 pending 条目由本实例接管重投（消费者崩溃接管延迟 = min-idle，v2.3 B2）。
     * <p>P4 ⑤（2026-11-24）防饥饿改造：① PEL 扫描由「按 ID 序前 READ_COUNT 条」改<b>全量分页迭代</b>——
     * 旧实现最老的 100 条若全部不可认领，更高 ID 永不被扫描（48 条 13.5h 冻结、counter 恒=1 的截断机制）；
     * ② 在途登记由永久排除改<b>僵尸降级</b>（超龄且不在片 FIFO 才可认领，见 {@link BotLoop#protectedFromClaim}）；
     * ③ tick/接管/僵尸计数指标（relay_xclaim_*）——「reclaim 从未执行/从未 claim」类问题指标直读。</p>
     */
    @Scheduled(fixedDelay = 10000, scheduler = com.relaygate.config.SchedulingDomains.QUEUE)
    public void reclaimOrphanPending() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.QUEUE_XCLAIM);
        if (shuttingDown) {
            return;
        }
        metrics.count("relay_xclaim_tick_total");
        long minIdleMillis = TimeUnit.SECONDS.toMillis(relayProperties.getQueue().getXclaimMinIdleSeconds());
        for (BotLoop loop : loops.values()) {
            try {
                RecordIds eligible = scanPendingEligible(loop, minIdleMillis);
                if (eligible.isEmpty()) {
                    continue;
                }
                List<MapRecord<String, Object, Object>> claimed = redisTemplate.opsForStream().claim(
                        RedisKeys.mainStream(loop.botKey), GROUP, loop.consumerName,
                        Duration.ofMillis(minIdleMillis), eligible.array());
                for (MapRecord<String, Object, Object> record : claimed) {
                    log.info("XCLAIM 接管 botKey={} entry={}", loop.botKey, record.getId().getValue());
                    metrics.count("relay_xclaim_claim_total", "botKey", loop.botKey);
                    // 与主循环共用同一套分片机制（容量修复①：同片 FIFO + 同一有界并发预算，
                    // 不再逐记录起无界线程）；串行域 (botKey, chatId) 跨两路径统一——
                    // 被接管旧消息与新投递消息同片互斥、按入队顺序投出
                    loop.claim(record);
                }
            } catch (Exception e) {
                log.warn("XCLAIM 回收失败 botKey={}: {}", loop.botKey, e.getMessage());
            }
        }
    }

    /**
     * 全量分页扫描单 bot PEL，收集可接管条目（P4 ⑤ 候选 A 修复）。
     * 闭区间翻页 + seen 去重（Spring Data 闭区间含上轮末条，原地踏步即断出）；页未满即到尾。
     */
    private RecordIds scanPendingEligible(BotLoop loop, long minIdleMillis) {
        java.util.List<org.springframework.data.redis.connection.stream.RecordId> eligible = new java.util.ArrayList<>();
        Set<String> seen = new HashSet<>();
        String from = null;
        while (true) {
            org.springframework.data.domain.Range<String> range = from == null
                    ? org.springframework.data.domain.Range.unbounded()
                    : org.springframework.data.domain.Range.closed(from, "+");
            org.springframework.data.redis.connection.stream.PendingMessages pending =
                    redisTemplate.opsForStream().pending(RedisKeys.mainStream(loop.botKey), GROUP,
                            range, READ_COUNT);
            if (pending == null || pending.isEmpty()) {
                break;
            }
            int pageSize = 0;
            String last = null;
            for (org.springframework.data.redis.connection.stream.PendingMessage p : pending) {
                pageSize++;
                last = p.getId().getValue();
                if (seen.add(p.getId().getValue())) {
                    Duration idle = p.getElapsedTimeSinceLastDelivery();
                    if (idle != null && idle.toMillis() >= minIdleMillis
                            && !loop.protectedFromClaim(p.getId().getValue())) {
                        eligible.add(p.getId());
                    }
                }
            }
            if (pageSize < READ_COUNT || last == null) {
                break;   // 到尾
            }
            if (!seen.isEmpty() && from != null && last.equals(from)) {
                break;   // 无进展防御（整页皆为已见条目）
            }
            from = last;
        }
        return new RecordIds(
                eligible.toArray(new org.springframework.data.redis.connection.stream.RecordId[0]));
    }

    /**
     * XCLAIM 候选筛选：idle ≥ min-idle 且未被在途保护（回归 BUG-A：分片 FIFO 排队 dwell 可超 45s，
     * 排队中条目不算孤儿；保护判定见 {@link BotLoop#protectedFromClaim}——P4 ⑤ 后含僵尸降级语义）。
     */
    static RecordIds pendingEligible(
            org.springframework.data.redis.connection.stream.PendingMessages pending, long minIdleMillis,
            java.util.function.Predicate<String> protectedFromClaim) {
        java.util.List<org.springframework.data.redis.connection.stream.RecordId> ids = new java.util.ArrayList<>();
        for (org.springframework.data.redis.connection.stream.PendingMessage p : pending) {
            Duration idle = p.getElapsedTimeSinceLastDelivery();
            if (idle != null && idle.toMillis() >= minIdleMillis
                    && !protectedFromClaim.test(p.getId().getValue())) {
                ids.add(p.getId());
            }
        }
        return new RecordIds(
                ids.toArray(new org.springframework.data.redis.connection.stream.RecordId[0]));
    }

    /**
     * 单 bot 消费循环。
     */
    class BotLoop implements Runnable {

        /** 所属 bot */
        final String botKey;

        /** 消费者名（组内唯一：实例标识隔离多实例） */
        final String consumerName;

        /** 循环开关 */
        volatile boolean running = true;

        /** in-flight 计数（优雅停机消化依据；分片路径涵盖已入片未投条目） */
        final AtomicInteger inFlight = new AtomicInteger();

        /**
         * 在途条目登记（entryId → 登记时刻+分片路由键；回归 BUG-A 2026-11-20，P4 ⑤ 降级改造 2026-11-24）：
         * 分片 FIFO 排队等待计入 PEL idle——排干积压突峰时队尾 dwell 可超 xclaim-min-idle 45s
         * （54000 条/8 片×RTT≈64s，慢窗可至分钟级），旧「最坏持有 37s<45s」数学未计排队维度，
         * XCLAIM 会误抢尚在排队未投的条目重投（R1 实测重复 0.69% 破 0.1% 红线）。
         * 登记于入片（dispatch/handleRaw 入口），注销于 handle 终局 finally——成功 ACK/XDEL、
         * 死信、异常路径全注销。<b>P4 ⑤：泄漏登记不再是永久免接管</b>——超龄且不在片 FIFO
         * 判僵尸可认领（见 {@link #protectedFromClaim}），把「永久排除」降级为最坏 {@link
         * StreamConsumer#INFLIGHT_ZOMBIE_MS}；排队中条目（仍在片 FIFO）不受年龄影响、永远保护。
         * 限单实例内：跨实例在途不可见（本部署单活跃消费者）。
         */
        final ConcurrentHashMap<String, InFlightReg> inFlightRegs = new ConcurrentHashMap<>();

        /** 分片并行度（relay.queue.deliver-concurrency-per-bot；0=读循环 inline 串行旧路径） */
        private final int deliverConcurrency;

        /** 路由键 → 分片（片内 FIFO 串行、片间并行；XCLAIM 接管同片入队。条目轻量，按 chat 数有界，不清理——清理须与 offer 竞态协调，破坏串行域，得不偿失） */
        private final Map<String, Shard> shards = new ConcurrentHashMap<>();

        /** 有界共享投递执行器（主循环与 XCLAIM 同一并发预算；虚拟线程固定池——重试退避挂线程最坏 37s 无压力） */
        private final java.util.concurrent.ExecutorService deliverExecutor;

        BotLoop(String botKey, String instanceId) {
            this.botKey = botKey;
            this.consumerName = "cg-" + instanceId;
            this.deliverConcurrency = relayProperties.getQueue().getDeliverConcurrencyPerBot();
            this.deliverExecutor = deliverConcurrency > 0
                    ? java.util.concurrent.Executors.newFixedThreadPool(deliverConcurrency,
                            Thread.ofVirtual().name("deliver-" + botKey + "-").factory())
                    : null;
        }

        @Override
        public void run() {
            StreamOperations<String, Object, Object> streamOps = redisTemplate.opsForStream();
            while (running) {
                try {
                    List<MapRecord<String, Object, Object>> records = streamOps.read(
                            Consumer.from(GROUP, consumerName),
                            org.springframework.data.redis.connection.stream.StreamReadOptions.empty()
                                    .count(READ_COUNT).block(READ_BLOCK),
                            StreamOffset.create(RedisKeys.mainStream(botKey), ReadOffset.lastConsumed()));
                    if (records == null || records.isEmpty()) {
                        continue;
                    }
                    for (MapRecord<String, Object, Object> record : records) {
                        if (deliverExecutor != null) {
                            // 分片并行：读循环只做解析+入片即返回，不等待任何分片（禁批间 join）
                            dispatch(record);
                        } else {
                            // deliver-concurrency=0：回退旧串行（读循环 inline 逐条）
                            handleRaw(record);
                        }
                    }
                } catch (Exception e) {
                    // Redis 故障：退避后重试（降级状态由生产侧/探测标记，此处不退出循环）
                    log.warn("消费读取异常 botKey={}: {}", botKey, e.getMessage());
                    sleepQuiet(1000);
                }
            }
        }

        /** 串行回退入口（deliver-concurrency=0）：解析后 inline 处理，投递阻塞读循环（旧行为） */
        void handleRaw(MapRecord<String, Object, Object> record) {
            inFlightRegs.put(record.getId().getValue(), new InFlightReg(System.currentTimeMillis(), null));
            inFlight.incrementAndGet();
            publishInflight();
            try {
                handle(record, parsePayload(record));
            } finally {
                inFlight.decrementAndGet();
                publishInflight();
            }
        }

        /** 分片投递入口（主循环）：解析路由键入片 FIFO，片内串行、片间并行 */
        void dispatch(MapRecord<String, Object, Object> record) {
            inFlightRegs.put(record.getId().getValue(), new InFlightReg(System.currentTimeMillis(), null));
            inFlight.incrementAndGet();
            publishInflight();
            UnifiedMessage message = parsePayload(record);
            if (message == null) {
                // 坏 payload：无路由键可分片，就地 ACK+DEL 清除（防毒丸堵队列）
                try {
                    handle(record, null);
                } finally {
                    inFlight.decrementAndGet();
                    publishInflight();
                }
                return;
            }
            String shardKey = shardKey(message);
            // 入片刷新登记的分片路由键：僵尸判定据此查片 FIFO 成员（在队=合法排队，永保护）
            inFlightRegs.put(record.getId().getValue(), new InFlightReg(System.currentTimeMillis(), shardKey));
            shards.computeIfAbsent(shardKey, k -> new Shard()).offer(new Dispatched(record, message));
        }

        /**
         * 在途保护判定（P4 ⑤ 僵尸降级）：未登记=可认领；登记未超龄=保护（排队/投递中）；
         * 超龄（>{@link StreamConsumer#INFLIGHT_ZOMBIE_MS}）且<b>不在其分片 FIFO</b>=僵尸可认领
         * （handle 内绕过 IO 超时的永久阻塞致 finally 不达、登记泄漏——XCLAIM 兜底不得被永久堵死）。
         * 超龄但仍在片 FIFO=慢窗合法排队（dwell 分钟级），永远保护——BUG-A 防误抢语义不因年龄回退。
         * 极端 IO 挂起超 2×37s 的在投条目可能被误判僵尸重投，重复由 agent 幂等兜底（at-least-once 口径）。
         */
        boolean protectedFromClaim(String entryId) {
            InFlightReg reg = inFlightRegs.get(entryId);
            if (reg == null) {
                return false;
            }
            if (System.currentTimeMillis() - reg.at() < INFLIGHT_ZOMBIE_MS) {
                return true;
            }
            if (reg.shardKey() != null) {
                Shard shard = shards.get(reg.shardKey());
                if (shard != null && shard.containsEntry(entryId)) {
                    return true;   // 慢窗排队中：dwell 可分钟级，不设年龄上限
                }
            }
            metrics.count("relay_xclaim_zombie_total", "botKey", botKey);
            return false;
        }

        /** XCLAIM 接管入口：与主循环共用同片 FIFO（串行域 (botKey, chatId) 跨路径统一） */
        void claim(MapRecord<String, Object, Object> record) {
            if (deliverExecutor == null) {
                // 串行回退：不在 @Scheduled 调度线程投递（最坏 37s/条会冻结全部定时任务），转虚拟线程逐条
                Thread.ofVirtual().name("xclaim-" + botKey + "-" + record.getId().getValue())
                        .start(() -> handleRaw(record));
                return;
            }
            dispatch(record);
        }

        /** 串行域路由键：chatId（单聊 chatId 空串落 userId，与限流层级口径一致） */
        private static String shardKey(UnifiedMessage message) {
            return message.chatId() == null || message.chatId().isBlank()
                    ? "user:" + message.userId()
                    : "chat:" + message.chatId();
        }

        /** in-flight gauge 发布（压测对账） */
        private void publishInflight() {
            metrics.deliverInflight(botKey, inFlight.get());
        }

        /**
         * 处理单条（已计 in-flight，由入口负责）：成功 XACK+XDEL；耗尽进死信（每步审计）。
         * 片内重试保持 inline 阻塞（deliverWithBackoff 原样）——异步重排会破坏 XCLAIM min-idle 45s
         * 的「最坏持有 37s」数学，并加剧重试插队乱序。
         */
        void handle(MapRecord<String, Object, Object> record, UnifiedMessage message) {
            try {
                // 消费线程无 HTTP 上下文（traceId 属回调线程），以 messageId 关联全链路日志
                MDC.put("messageId", record.getId().getValue());
                if (message == null) {
                    ackAndDelete(record);
                    return;
                }
                // seq 回填：entry id 即同秒次级排序键（正常路径）
                UnifiedMessage enriched = withSeq(message, record.getId().getValue());
                RelayException failure = deliverWithBackoff(enriched, record);
                if (failure == null) {
                    ackAndDelete(record);
                    return;
                }
                moveToDeadLetter(record, enriched, failure);
            } finally {
                MDC.remove("messageId");
                inFlightRegs.remove(record.getId().getValue());   // 终局注销（含死信/异常路径，防泄漏；遗漏由僵尸降级兜底）
                inFlight.decrementAndGet();
                publishInflight();
            }
        }

        /** 单分片：持久 FIFO + 独占消化权（active 标记）。offer 与 drain 的激活/释放全在分片监视锁内，
         *  无丢失唤醒：drain 释放后重查非空即重新激活提交。 */
        final class Shard {

            /** 片内待投队列（FIFO 即投递顺序保证） */
            private final java.util.ArrayDeque<Dispatched> queue = new java.util.ArrayDeque<>();

            /** 是否有消化任务持有本片（true=有，串行保证） */
            private boolean active = false;

            synchronized void offer(Dispatched d) {
                queue.add(d);
                if (!active) {
                    active = true;
                    submitDrain();
                }
            }

            private synchronized Dispatched poll() {
                return queue.poll();
            }

            private synchronized boolean isEmpty() {
                return queue.isEmpty();
            }

            /** 条目是否仍在片内排队（僵尸判定用：在队=合法慢窗排队，XCLAIM 永保护——P4 ⑤） */
            synchronized boolean containsEntry(String entryId) {
                for (Dispatched d : queue) {
                    if (d.record().getId().getValue().equals(entryId)) {
                        return true;
                    }
                }
                return false;
            }

            private synchronized boolean tryActivate() {
                if (active) {
                    return false;
                }
                active = true;
                return true;
            }

            /** 提交消化任务到共享执行器（停机竞态被拒时就地消化，不丢已入片消息） */
            private void submitDrain() {
                try {
                    deliverExecutor.execute(this::drain);
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    log.info("分片消化被拒（停机中），就地消化 botKey={} 剩余={}", botKey, queue.size());
                    drain();
                }
            }

            /** 消化循环：逐条处理直到片空；单条意外异常不中断本片后续（该条不 ACK，45s 后 XCLAIM 接管重投） */
            private void drain() {
                try {
                    Dispatched d;
                    while ((d = poll()) != null) {
                        try {
                            handle(d.record(), d.message());
                        } catch (Exception e) {
                            log.error("分片投递意外异常（条目保留待 XCLAIM）botKey={} entry={}: {}",
                                    botKey, d.record().getId().getValue(), e.getMessage(), e);
                        }
                    }
                } finally {
                    synchronized (this) {
                        active = false;
                    }
                    // 防丢失唤醒：释放后重查非空再激活（与 offer 的检查-提交互斥于同一把锁）
                    if (!isEmpty() && tryActivate()) {
                        submitDrain();
                    }
                }
            }
        }

        /** 已解析待投条目（解析一次，入片与投递共用） */
        record Dispatched(MapRecord<String, Object, Object> record, UnifiedMessage message) {
        }

        /** 在途登记条目：登记时刻 + 分片路由键（null=串行路径/入片前，僵尸判定不查 FIFO） */
        record InFlightReg(long at, String shardKey) {
        }

        /** 钉死退避 1s/2s/4s：3 次投递后仍失败返回最后异常（最坏持有 37s=3×10s+7s，v2.3 B2） */
        private RelayException deliverWithBackoff(UnifiedMessage message,
                                                  MapRecord<String, Object, Object> record) {
            int maxRetries = relayProperties.getQueue().getMaxRetries();
            List<Integer> backoffs = relayProperties.getQueue().getRetryBackoffSeconds();
            RelayException last = null;
            for (int attempt = 1; attempt <= maxRetries; attempt++) {
                try {
                    BotRuntimeConfig bot = botConfigRegistry.getBot(message.botKey()).orElse(null);
                    if (bot == null) {
                        // bot 已下线：进死信留档（不无限重试）
                        return new RelayException(com.relaygate.common.exception.ErrorCode.BOT_NOT_FOUND,
                                "botKey=" + message.botKey() + " 已下线");
                    }
                    agentClient.deliver(bot, message);
                    metrics.count("relay_deliver_total", "botKey", message.botKey(), "result", "ok");
                    auditLogger.log(AuditEvent.builder()
                            .action(AuditAction.DELIVER.getCode())
                            .result("ok")
                            .botKey(message.botKey())
                            .msgId(message.msgId())
                            .messageId(message.messageId())
                            .context(Map.of("attempt", String.valueOf(attempt), "entry", record.getId().getValue()))
                            .build());
                    return null;
                } catch (RelayException e) {
                    last = e;
                    metrics.count("relay_deliver_total", "botKey", message.botKey(), "result", "fail");
                    log.warn("投递失败 botKey={} msgId={} 第{}次: {}",
                            message.botKey(), message.msgId(), attempt, e.getMessage());
                    // 每次失败后退避（含最后一次，与最坏持有 37s 口径一致）
                    int backoffIdx = Math.min(attempt - 1, backoffs.size() - 1);
                    sleepQuiet(TimeUnit.SECONDS.toMillis(backoffs.get(backoffIdx)));
                }
            }
            return last;
        }

        /** 进死信 stream（无 MAXLEN，人工处理前不丢）+ 审计；随后 XACK+XDEL 主队列 */
        private void moveToDeadLetter(MapRecord<String, Object, Object> record, UnifiedMessage message,
                                      RelayException failure) {
            try {
                Map<String, String> fields = new HashMap<>();
                fields.put(FIELD_PAYLOAD, MAPPER.writeValueAsString(message));
                fields.put(FIELD_FAIL_REASON, truncate(String.valueOf(failure.getMessage())));
                fields.put(FIELD_RETRY_COUNT, String.valueOf(relayProperties.getQueue().getMaxRetries()));
                redisTemplate.opsForStream().add(RedisKeys.deadStream(botKey), fields);
                // 口径=「进死信流次数」：同 msgId 重复进流（WAL 重放/熔断反复等）会重复计数——
                // 面板/告警的「死信新增」须用 relay_deadletter_new_total（PG 实际新增行，v2.11 步骤 19）
                metrics.count("relay_deadletter_enqueue_total", "botKey", botKey);
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.DEAD_LETTER.getCode())
                        .result("exhausted")
                        .botKey(botKey)
                        .msgId(message.msgId())
                        .messageId(message.messageId())
                        .reason(failure.getErrorCode().getCode() + "")
                        .context(Map.of("failReason", truncate(String.valueOf(failure.getMessage()))))
                        .build());
            } catch (Exception e) {
                // 死信 XADD 失败：保留主队列条目不 ACK，消费循环稍后重试本条（可能重复投递，幂等兜底）
                log.error("死信写入失败（主队列条目保留待重试）botKey={} entry={}: {}",
                        botKey, record.getId().getValue(), e.getMessage());
                return;
            }
            ackAndDelete(record);
        }

        /** XACK + XDEL（Lua 原子化，防两步间崩溃残留条目致 XLEN 失真） */
        private void ackAndDelete(MapRecord<String, Object, Object> record) {
            redisTemplate.execute(ackDelScript, List.of(RedisKeys.mainStream(botKey)),
                    GROUP, record.getId().getValue());
        }

        /** 解析条目 payload（坏行跳过：审计 + 清除，防毒丸堵队列） */
        private UnifiedMessage parsePayload(MapRecord<String, Object, Object> record) {
            Object payload = record.getValue().get(FIELD_PAYLOAD);
            if (payload == null) {
                log.error("条目缺 payload 字段，跳过 botKey={} entry={}", botKey, record.getId().getValue());
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.DEAD_LETTER.getCode())
                        .result("bad_payload")
                        .botKey(botKey)
                        .context(Map.of("entry", record.getId().getValue()))
                        .build());
                return null;
            }
            try {
                return MAPPER.readValue(String.valueOf(payload), UnifiedMessage.class);
            } catch (Exception e) {
                log.error("条目 payload 解析失败，跳过 entry={}: {}", record.getId().getValue(), e.getMessage());
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.DEAD_LETTER.getCode())
                        .result("bad_payload")
                        .botKey(botKey)
                        .context(Map.of("entry", record.getId().getValue(),
                                "error", truncate(e.getMessage())))
                        .build());
                return null;
            }
        }

        void stop() {
            running = false;
            if (deliverExecutor != null) {
                // 不再接受新任务；已入片/排队任务继续消化（awaitDrain 按 in-flight 归零等待）
                deliverExecutor.shutdown();
            }
        }

        void awaitDrain(long deadlineMillis) {
            while (inFlight.get() > 0 && System.currentTimeMillis() < deadlineMillis) {
                sleepQuiet(100);
            }
        }
    }

    private static UnifiedMessage withSeq(UnifiedMessage src, String seq) {
        return new UnifiedMessage(src.botKey(), src.type(), src.corpId(), src.chatId(), src.userId(),
                src.msgType(), src.content(), src.msgId(), src.messageId(), seq,
                src.responseUrl(), src.reqId(), src.raw(), src.ts(), src.tsSource());
    }

    private static void sleepQuiet(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String truncate(String s) {
        return s != null && s.length() > 500 ? s.substring(0, 500) : String.valueOf(s);
    }

    /** RecordId 数组小包装（可读性；包可见供单测断言） */
    record RecordIds(org.springframework.data.redis.connection.stream.RecordId[] array) {
        boolean isEmpty() {
            return array == null || array.length == 0;
        }
    }
}
