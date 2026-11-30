package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.InstanceIdentity;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.relay.AgentClient;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.StreamOperations;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 分片并行投递验收（容量修复①）：
 * ① 串行域统一 (botKey, chatId)——同 chat 严格串行（含主循环 dispatch 与 XCLAIM claim 两路径共用同片 FIFO），
 *    不同 chat 并行（读循环不被慢分片阻塞）；
 * ② 交错大批量入片下片内 FIFO 顺序不破坏（计数器捕获乱序）；
 * ③ deliver-concurrency=0 回退旧行为（读循环 inline 串行投出）。
 * 背景：旧 per-bot 串行结构吞吐天花板 ≈ 1/RTT（S1 实测 ~104 msg/s），200/s 积压结构性成因。
 */
class StreamConsumerShardTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private StringRedisTemplate redisTemplate;
    @SuppressWarnings("unchecked")
    private final StreamOperations<String, Object, Object> streamOps = mock(StreamOperations.class);
    private RelayProperties properties;
    private BotConfigRegistry botConfigRegistry;
    private AgentClient agentClient;
    private InstanceIdentity identity;
    private StreamConsumer consumer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        // ackAndDelete 的 Lua 执行（成功路径 ACK+XDEL；返回值生产侧不消费）
        when(redisTemplate.execute(any(org.springframework.data.redis.core.script.RedisScript.class),
                any(List.class), any(Object[].class))).thenReturn(0L);
        properties = new RelayProperties();
        botConfigRegistry = mock(BotConfigRegistry.class);
        BotRuntimeConfig bot = mock(BotRuntimeConfig.class);
        when(botConfigRegistry.getBot(any())).thenReturn(Optional.of(bot));
        agentClient = mock(AgentClient.class);
        identity = mock(InstanceIdentity.class);
        when(identity.id()).thenReturn("test");
    }

    private StreamConsumer.BotLoop newLoop(int concurrency) {
        properties.getQueue().setDeliverConcurrencyPerBot(concurrency);
        consumer = new StreamConsumer(redisTemplate, properties, botConfigRegistry,
                agentClient, new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()), identity);
        return consumer.new BotLoop("demo", "test");
    }

    /** 构造主队列条目（payload 为 UnifiedMessage JSON，与生产 XADD 字段一致） */
    private static MapRecord<String, Object, Object> rec(String entryId, String chatId, String userId,
                                                         String msgId) throws Exception {
        UnifiedMessage msg = new UnifiedMessage("demo", BotType.SMART, "ww", chatId, userId, "text",
                "内容", msgId, "mid-" + msgId, null, null, null, null, 1700000000L, null);
        String payload = MAPPER.writeValueAsString(msg);
        return (MapRecord<String, Object, Object>) (MapRecord<?, ?, ?>) MapRecord
                .create("relay:stream:demo:main", Map.of(StreamConsumer.FIELD_PAYLOAD, payload))
                .withId(org.springframework.data.redis.connection.stream.RecordId.of(entryId));
    }

    @Test
    void sameChatSerialAcrossMainAndClaimWhileDistinctChatsParallel() throws Exception {
        // 验收①：a1 持片阻塞期间——chat-b（不同片）照常投出（片间并行），
        // chat-a 的 XCLAIM 接管消息 a2（同片）不得开投；a1 释放后 a2 严格接续
        StreamConsumer.BotLoop loop = newLoop(4);
        CountDownLatch a1Entered = new CountDownLatch(1);
        CountDownLatch releaseA1 = new CountDownLatch(1);
        CountDownLatch b1Done = new CountDownLatch(1);
        CountDownLatch a2Done = new CountDownLatch(1);
        List<String> order = Collections.synchronizedList(new ArrayList<>());

        org.mockito.Mockito.doAnswer(inv -> {
            UnifiedMessage m = inv.getArgument(1);
            if ("chat-a".equals(m.chatId()) && "m-a1".equals(m.msgId())) {
                a1Entered.countDown();
                assertTrue(releaseA1.await(5, TimeUnit.SECONDS), "a1 等待释放（测试驱动阻塞）");
                order.add("a1");
            } else if ("chat-a".equals(m.chatId())) {
                order.add("a2");
                a2Done.countDown();
            } else {
                order.add("b1");
                b1Done.countDown();
            }
            return null;
        }).when(agentClient).deliver(any(), any());

        loop.dispatch(rec("1-1", "chat-a", "u1", "m-a1"));   // 主循环路径入片 a
        assertTrue(a1Entered.await(2, TimeUnit.SECONDS), "a1 已进入投递");
        loop.dispatch(rec("1-2", "chat-b", "u2", "m-b1"));   // 主循环路径入片 b
        loop.claim(rec("0-9", "chat-a", "u1", "m-a2"));      // XCLAIM 接管路径 → 必须同片 a

        assertTrue(b1Done.await(2, TimeUnit.SECONDS), "片间并行：a1 阻塞不堵 chat-b");
        assertFalse(a2Done.await(200, TimeUnit.MILLISECONDS), "同片串行：a1 持片期间 a2 不得投出");
        releaseA1.countDown();
        assertTrue(a2Done.await(2, TimeUnit.SECONDS), "a1 出片后 a2 接续投出");
        assertEquals(List.of("b1", "a1", "a2"), order, "b1 与 a1 并行在场；a2 严格在 a1 后（跨路径同片）");

        loop.awaitDrain(System.currentTimeMillis() + 5000);
        assertEquals(0, loop.inFlight.get(), "in-flight 涵盖全部分片并归零");
        loop.stop();
    }

    @Test
    void interleavedDispatchKeepsPerChatFifoOrder() throws Exception {
        // 验收②：4 个串行域（3 chat + 1 单聊 userId 路由）× 60 条交错 dispatch，
        // 片内按入队顺序投出（计数器捕获乱序）、片间并行真实发生（max 并行 > 1）
        StreamConsumer.BotLoop loop = newLoop(6);
        int perChat = 60;
        Map<String, List<String>> deliveredByChat = new ConcurrentHashMap<>();
        AtomicInteger inDeliver = new AtomicInteger();
        AtomicInteger maxInDeliver = new AtomicInteger();
        org.mockito.Mockito.doAnswer(inv -> {
            UnifiedMessage m = inv.getArgument(1);
            int cur = inDeliver.incrementAndGet();
            maxInDeliver.accumulateAndGet(cur, Math::max);
            try {
                Thread.sleep(1);   // 在场窗口须覆盖 sleep——片间并行时多分片同时在场
            } finally {
                inDeliver.decrementAndGet();
            }
            String key = (m.chatId() == null || m.chatId().isBlank()) ? "user:" + m.userId() : m.chatId();
            deliveredByChat.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()))
                    .add(m.msgId());
            return null;
        }).when(agentClient).deliver(any(), any());

        List<String> chats = List.of("chat-a", "chat-b", "chat-c", "");   // 末位空 chatId=单聊落 userId
        List<String>[] expected = new List[chats.size()];
        for (int i = 0; i < chats.size(); i++) {
            expected[i] = new ArrayList<>();
        }
        for (int r = 0; r < perChat; r++) {
            for (int c = 0; c < chats.size(); c++) {
                String msgId = "m-" + c + "-" + r;
                expected[c].add(msgId);
                loop.dispatch(rec((r + 1) + "-" + (c + 1), chats.get(c), "u-single", msgId));
            }
        }
        loop.awaitDrain(System.currentTimeMillis() + 30000);

        for (int c = 0; c < chats.size(); c++) {
            String key = chats.get(c).isBlank() ? "user:u-single" : chats.get(c);
            assertEquals(expected[c], deliveredByChat.get(key),
                    "片内 FIFO 顺序不破坏（" + key + "）");
        }
        assertTrue(maxInDeliver.get() >= 2, "片间并行真实发生（观测 max 并行=" + maxInDeliver.get() + "）");
        loop.stop();
    }

    //
    // ---- 回归 BUG-A（2026-11-20 回归报告）：XCLAIM 误抢分片排队中的条目 → 重复投递 ----
    //

    @Test
    void pendingEligibleExcludesInFlightRegisteredEntries() {
        // 纯逻辑判别：idle≥45s 且未在途保护才可接管——分片排队 dwell 超 45s 的条目受登记保护
        java.util.function.Predicate<String> protectedFn = "4-4"::equals;   // 4-4=排队中（已入片未投）
        org.springframework.data.redis.connection.stream.PendingMessages pending =
                new org.springframework.data.redis.connection.stream.PendingMessages(
                        StreamConsumer.GROUP, List.of(
                                pm("4-4", java.time.Duration.ofSeconds(60)),   // 在途登记 → 排除
                                pm("5-5", java.time.Duration.ofSeconds(30)),   // idle 未成熟 → 排除
                                pm("9-9", java.time.Duration.ofSeconds(60)))); // 真孤儿 → 接管
        StreamConsumer.RecordIds eligible = StreamConsumer.pendingEligible(pending, 45_000, protectedFn);
        assertEquals(List.of("9-9"), java.util.Arrays.stream(eligible.array())
                .map(r -> r.getValue()).toList(), "在途登记与未成熟条目均被排除");
    }

    @Test
    void reclaimSkipsQueuedEntriesAndStealsOnlyTrueOrphans() throws Exception {
        // 集成（回归 R1 场景微缩）：chat-a r1 持片阻塞（排队 dwell 语义），同 bot 另有真孤儿 9-9；
        // XCLAIM tick 只接管 9-9，不碰 r1 → 重复 0
        newLoop(2);
        // reconcile 起真循环（enabledBots 返回 demo bot）
        org.mockito.Mockito.reset(botConfigRegistry);
        com.relaygate.config.BotRuntimeConfig bot = org.mockito.Mockito.mock(com.relaygate.config.BotRuntimeConfig.class);
        org.mockito.Mockito.when(bot.botKey()).thenReturn("demo");
        org.mockito.Mockito.when(botConfigRegistry.getBot(any())).thenReturn(Optional.of(bot));
        org.mockito.Mockito.when(botConfigRegistry.enabledBots()).thenReturn(List.of(bot));
        // 读循环空转防热自旋
        when(streamOps.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)))
                .thenAnswer(inv -> {
                    Thread.sleep(100);
                    return null;
                });
        consumer.reconcile();
        StreamConsumer.BotLoop live = consumer.loops.get("demo");
        assertTrue(live != null, "reconcile 已建循环");

        CountDownLatch a1Entered = new CountDownLatch(1);
        CountDownLatch releaseA1 = new CountDownLatch(1);
        AtomicInteger a1Deliveries = new AtomicInteger();
        org.mockito.Mockito.doAnswer(inv -> {
            UnifiedMessage m = inv.getArgument(1);
            if ("chat-a".equals(m.chatId())) {
                a1Entered.countDown();
                releaseA1.await(5, TimeUnit.SECONDS);
                a1Deliveries.incrementAndGet();
            }
            return null;
        }).when(agentClient).deliver(any(), any());

        live.dispatch(rec("5-5", "chat-a", "u1", "m-a1"));   // 入片 a 并阻塞（登记中）
        assertTrue(a1Entered.await(2, TimeUnit.SECONDS));

        // PEL 视角：r1（idle 60s，登记在途）+ 真孤儿 9-9（idle 60s）
        when(streamOps.pending(anyString(), anyString(), any(org.springframework.data.domain.Range.class), anyLong()))
                .thenReturn(new org.springframework.data.redis.connection.stream.PendingMessages(
                        StreamConsumer.GROUP, List.of(pm("5-5", java.time.Duration.ofSeconds(60)),
                        pm("9-9", java.time.Duration.ofSeconds(60)))));
        java.util.List<String> claimedIds = Collections.synchronizedList(new ArrayList<>());
        when(streamOps.claim(anyString(), anyString(), anyString(), any(java.time.Duration.class),
                org.mockito.ArgumentMatchers.<org.springframework.data.redis.connection.stream.RecordId>any()))
                .thenAnswer(inv -> {
                    // varargs 可能以单元素或数组形态到达，双形态兼容
                    Object arg = inv.getArgument(4);
                    Object[] ids = arg instanceof Object[] arr ? arr : new Object[]{arg};
                    for (Object id : ids) {
                        claimedIds.add(((org.springframework.data.redis.connection.stream.RecordId) id).getValue());
                    }
                    return List.of();
                });

        consumer.reclaimOrphanPending();
        assertEquals(List.of("9-9"), claimedIds, "仅真孤儿被接管，排队中条目不被误抢");

        releaseA1.countDown();
        live.awaitDrain(System.currentTimeMillis() + 5000);
        assertEquals(1, a1Deliveries.get(), "r1 恰投一次（重复=0）");
        consumer.loops.values().forEach(StreamConsumer.BotLoop::stop);
    }

    /** 构造 PEL 条目 */
    private static org.springframework.data.redis.connection.stream.PendingMessage pm(
            String id, java.time.Duration idle) {
        return new org.springframework.data.redis.connection.stream.PendingMessage(
                org.springframework.data.redis.connection.stream.RecordId.of(id),
                org.springframework.data.redis.connection.stream.Consumer.from(StreamConsumer.GROUP, "cg-dead"),
                idle, 1L);
    }

    //
    // ---- P4 ⑤（2026-11-24）：XCLAIM 防饥饿——在途僵尸降级 + PEL 全量分页扫描 ----
    //

    @Test
    void zombieRegistrationDowngradedButQueuedEntryForeverProtected() throws Exception {
        // P4 ⑤ 候选 B：登记泄漏不再永久堵死 XCLAIM——超龄（>74s）且不在片 FIFO=僵尸可认领；
        // 超龄但仍在片 FIFO（慢窗排队 dwell 可分钟级）=合法排队永保护，BUG-A 防误抢语义不因年龄回退
        StreamConsumer.BotLoop loop = newLoop(2);
        CountDownLatch blockerEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        org.mockito.Mockito.doAnswer(inv -> {
            UnifiedMessage m = inv.getArgument(1);
            if ("m-block".equals(m.msgId())) {
                blockerEntered.countDown();
                release.await(5, TimeUnit.SECONDS);
            }
            return null;
        }).when(agentClient).deliver(any(), any());

        loop.dispatch(rec("5-0", "chat:a", "u1", "m-block"));
        assertTrue(blockerEntered.await(2, TimeUnit.SECONDS), "阻塞条目已持片");
        loop.dispatch(rec("5-2", "chat:a", "u1", "m-queued"));   // 同片排队（在 FIFO）
        long stale = System.currentTimeMillis() - StreamConsumer.INFLIGHT_ZOMBIE_MS - 26_000;
        // 拨老登记（模拟登记超龄）：5-2 在片 FIFO → 永保护；5-1 无分片（入片前/串行形态）→ 僵尸。
        // 5-2 的路由键取 dispatch 实际登记值（shardKey 编码="chat:"+chatId，勿手写易错）
        String queuedShardKey = loop.inFlightRegs.get("5-2").shardKey();
        loop.inFlightRegs.put("5-2", new StreamConsumer.BotLoop.InFlightReg(stale, queuedShardKey));
        loop.inFlightRegs.put("5-1", new StreamConsumer.BotLoop.InFlightReg(stale, null));
        loop.inFlightRegs.put("5-3", new StreamConsumer.BotLoop.InFlightReg(System.currentTimeMillis(), null));

        assertTrue(loop.protectedFromClaim("5-2"), "超龄但在片 FIFO=合法排队，永保护");
        assertFalse(loop.protectedFromClaim("5-1"), "超龄且不在片 FIFO=僵尸降级可认领");
        assertTrue(loop.protectedFromClaim("5-3"), "未超龄登记=保护（排队/投递中）");
        assertFalse(loop.protectedFromClaim("9-9"), "未登记=可认领");

        release.countDown();
        loop.awaitDrain(System.currentTimeMillis() + 5000);
        loop.stop();
    }

    @Test
    void reclaimScansBeyondFirstPageWhenAllIneligible() throws Exception {
        // P4 ⑤ 候选 A：PEL 前 READ_COUNT 条若全不可认领，更高 ID 的真孤儿仍须被扫到——
        // 48 条 13.5h 冻结（counter 恒=1+重启不解）的截断机制根治。首满页全未成熟（idle 30s），
        // 第二页孤儿 9-9（idle 60s）：全量分页迭代必须翻页接管
        newLoop(2);
        org.mockito.Mockito.reset(botConfigRegistry);
        com.relaygate.config.BotRuntimeConfig bot = org.mockito.Mockito.mock(com.relaygate.config.BotRuntimeConfig.class);
        org.mockito.Mockito.when(bot.botKey()).thenReturn("demo");
        org.mockito.Mockito.when(botConfigRegistry.getBot(any())).thenReturn(Optional.of(bot));
        org.mockito.Mockito.when(botConfigRegistry.enabledBots()).thenReturn(List.of(bot));
        // 读线程驻留（flaky 修复 2026-11-30）：reconcile 起的 consumer-demo 虚拟线程首轮 read 即
        // 驻留到收尾释放。原实现按 100ms 节拍持续打同一 streamOps mock，与主线程并发打桩/调用
        // pending、claim（Mockito 打桩非线程安全）——高负载下 pending 桩可被并发 read 竞走/丢失，
        // 扫描拿到默认 null 首页即断 → 假报「孤儿未被接管」（全量 3 跑 1 挂）。驻留后关键段内
        // mock 无任何并发调用，用例确定性化；读循环本就恒读 null，驻留不损失覆盖
        CountDownLatch readerParked = new CountDownLatch(1);
        CountDownLatch releaseReader = new CountDownLatch(1);
        when(streamOps.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)))
                .thenAnswer(inv -> {
                    readerParked.countDown();
                    releaseReader.await();   // 驻留整个用例（finally 必释放，无泄漏）
                    Thread.sleep(50);        // 释放后自限速，防 running=false 生效前热循环
                    return null;
                });
        consumer.reconcile();
        StreamConsumer.BotLoop live = consumer.loops.get("demo");
        assertTrue(live != null, "reconcile 已建循环");
        assertTrue(readerParked.await(5, TimeUnit.SECONDS), "读线程已驻留（此后 streamOps 无并发调用）");

        try {
            List<org.springframework.data.redis.connection.stream.PendingMessage> firstPage = new ArrayList<>();
            for (int i = 1; i <= StreamConsumer.READ_COUNT; i++) {   // 满页：全 idle 30s（不可认领）
                firstPage.add(pm("1-" + i, java.time.Duration.ofSeconds(30)));
            }
            when(streamOps.pending(anyString(), anyString(), any(org.springframework.data.domain.Range.class), anyLong()))
                    .thenAnswer(inv -> {
                        org.springframework.data.domain.Range<?> range = inv.getArgument(2);
                        boolean first = range.getLowerBound().getValue().isEmpty();   // unbounded=首页
                        List<org.springframework.data.redis.connection.stream.PendingMessage> page = first
                                ? firstPage
                                : List.of(pm("9-9", java.time.Duration.ofSeconds(60)));   // 翻页：孤儿
                        return new org.springframework.data.redis.connection.stream.PendingMessages(
                                StreamConsumer.GROUP, page);
                    });
            java.util.List<String> claimedIds = Collections.synchronizedList(new ArrayList<>());
            when(streamOps.claim(anyString(), anyString(), anyString(), any(java.time.Duration.class),
                    org.mockito.ArgumentMatchers.<org.springframework.data.redis.connection.stream.RecordId>any()))
                    .thenAnswer(inv -> {
                        Object arg = inv.getArgument(4);
                        Object[] ids = arg instanceof Object[] arr ? arr : new Object[]{arg};
                        for (Object id : ids) {
                            claimedIds.add(((org.springframework.data.redis.connection.stream.RecordId) id).getValue());
                        }
                        return List.of();
                    });

            consumer.reclaimOrphanPending();
            assertEquals(List.of("9-9"), claimedIds, "满页不可认领后继续翻页，高 ID 孤儿被接管（截断饥饿消除）");
        } finally {
            releaseReader.countDown();
            consumer.loops.values().forEach(StreamConsumer.BotLoop::stop);
        }
    }

    @Test
    void zeroConcurrencyFallsBackToInlineSerialInReaderThread() throws Exception {
        // 验收③：deliver-concurrency=0 回退旧行为——读循环线程内 inline 串行逐条
        StreamConsumer.BotLoop loop = newLoop(0);
        List<String> threads = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch delivered = new CountDownLatch(2);
        org.mockito.Mockito.doAnswer(inv -> {
            threads.add(Thread.currentThread().getName());
            delivered.countDown();
            return null;
        }).when(agentClient).deliver(any(), any());
        AtomicInteger reads = new AtomicInteger();
        when(streamOps.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)))
                .thenAnswer(inv -> {
                    if (reads.incrementAndGet() == 1) {
                        return List.of(rec("1-1", "chat-a", "u1", "m-1"),
                                rec("1-2", "chat-a", "u1", "m-2"));
                    }
                    Thread.sleep(50);   // 慢空转轮询，防热循环
                    return null;
                });

        Thread reader = Thread.ofVirtual().name("consumer-demo").start(loop::run);
        assertTrue(delivered.await(3, TimeUnit.SECONDS), "两条均已在读循环线程内投出");
        loop.stop();
        reader.join(3000);
        assertFalse(reader.isAlive());
        assertEquals(List.of("consumer-demo", "consumer-demo"), threads,
                "0 并发回退：投递发生在读循环线程 inline（旧行为），不建分片执行器");
    }
}
