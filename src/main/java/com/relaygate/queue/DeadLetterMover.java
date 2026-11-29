package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.InstanceIdentity;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.db.entity.DeadLetterEntity;
import com.relaygate.db.entity.DeadLetterStatus;
import com.relaygate.db.DeadLetterStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 死信搬运工：per-bot 死信 stream → PG dead_letter。
 * 归档成功才 XACK+XDEL；PG 不可用时死信滞留 stream（AOF 保底不丢）+ 指标告警。
 * 归档幂等：msgid 唯一约束 + ON CONFLICT DO NOTHING（防「PG 成功、删除前崩溃」重复搬运）。
 * 重放后再失败回炉（v2.22 裁定一 A）：INSERT 零命中且行 status=replayed 时条件 UPDATE 翻回
 * pending 回写最新失败信息——守卫零伤幂等，重放再失败从静默变可见。
 */
@Slf4j
@Component
public class DeadLetterMover {

    /** 搬运消费组名 */
    static final String GROUP = "dl-mover";

    /** PEL 回收空闲阈值：超过视为归属消费者已死/归档中断（搬运体量小，取宽裕值） */
    private static final Duration RECLAIM_MIN_IDLE = Duration.ofSeconds(60);

    /** 单轮回收回收条数上限 */
    private static final int RECLAIM_COUNT = 50;

    /** XACK+XDEL 原子化 Lua：两步间崩溃会残留「已 ACK 未删」死信条目 */
    static final String ACK_DEL_LUA = """
            redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
            redis.call('XDEL', KEYS[1], ARGV[2])
            return 1
            """;

    /** XACK+XDEL 脚本 */
    private final DefaultRedisScript<Long> ackDelScript = new DefaultRedisScript<>(ACK_DEL_LUA, Long.class);

    /** 消费者名（实例隔离） */
    private final String consumerName;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final org.springframework.data.redis.core.StringRedisTemplate redisTemplate;

    /** 死信存取 */
    private final DeadLetterStore deadLetterStore;

    /** bot 配置注册中心 */
    private final com.relaygate.config.BotConfigRegistry botConfigRegistry;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    public DeadLetterMover(org.springframework.data.redis.core.StringRedisTemplate redisTemplate,
                           DeadLetterStore deadLetterStore,
                           com.relaygate.config.BotConfigRegistry botConfigRegistry,
                           AuditLogger auditLogger,
                           RelayMetrics metrics,
                           com.relaygate.common.InstanceIdentity identity) {
        this.redisTemplate = redisTemplate;
        this.deadLetterStore = deadLetterStore;
        this.botConfigRegistry = botConfigRegistry;
        this.auditLogger = auditLogger;
        this.metrics = metrics;
        this.consumerName = "dlm-" + identity.id();
    }

    /** 每 10s 搬运一轮（死信低频，量小） */
    @Scheduled(fixedDelay = 10000, scheduler = com.relaygate.config.SchedulingDomains.QUEUE)
    public void moveRound() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.QUEUE_DEADLETTER);
        for (var bot : botConfigRegistry.enabledBots()) {
            String deadKey = RedisKeys.deadStream(bot.botKey());
            try {
                ensureGroup(deadKey);
                // 先回收 PEL：归档中断（PG 挂/进程崩溃）的死信停留在 pending，XREADGROUP ">"
                // 不会重投，无回收则该条死信永久滞留（不在 PG 表=不可查不可重放的幽灵消息）
                reclaimPending(bot.botKey(), deadKey);
                List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().read(
                        Consumer.from(GROUP, consumerName),
                        org.springframework.data.redis.connection.stream.StreamReadOptions.empty()
                                .count(50).block(Duration.ofMillis(200)),
                        StreamOffset.create(deadKey, ReadOffset.lastConsumed()));
                if (records == null) {
                    continue;
                }
                for (MapRecord<String, Object, Object> record : records) {
                    if (!archiveOne(bot.botKey(), record)) {
                        // PG 不可用：本轮该 bot 停止（滞留 stream），下轮再试
                        metrics.count("relay_pg_unavailable_total");
                        return;
                    }
                }
            } catch (RelayException e) {
                metrics.count("relay_pg_unavailable_total");
                log.warn("死信搬运 PG 不可用，滞留 stream botKey={}: {}", bot.botKey(), e.getMessage());
            } catch (Exception e) {
                log.warn("死信搬运异常 botKey={}: {}", bot.botKey(), e.getMessage());
            }
        }
    }

    /** 归档单条：成功（新插/回炉/已存在）→ XACK+XDEL；PG 异常向上抛 */
    private boolean archiveOne(String botKey, MapRecord<String, Object, Object> record) throws RelayException {
        Map<Object, Object> value = record.getValue();
        String payload = String.valueOf(value.get(StreamConsumer.FIELD_PAYLOAD));
        DeadLetterEntity entity = new DeadLetterEntity();
        entity.setBotKey(botKey);
        entity.setMsgId(extractField(payload, "msgId"));
        entity.setMessageId(extractField(payload, "messageId"));
        entity.setPayload(payload);
        entity.setFailReason(String.valueOf(value.get(StreamConsumer.FIELD_FAIL_REASON)));
        Object retryCount = value.get(StreamConsumer.FIELD_RETRY_COUNT);
        entity.setRetryCount(parseRetryCount(retryCount));
        entity.setStatus(DeadLetterStatus.PENDING.getCode());
        boolean inserted = deadLetterStore.archive(entity);   // ON CONFLICT DO NOTHING 幂等
        boolean requeued = false;
        if (!inserted) {
            // 行已存在：若为 replayed（重放后再失败）翻回 pending 回写最新失败信息（v2.22 裁定一 A，
            // WHERE status='replayed' 守卫零伤幂等）；零命中则行本就 pending（崩溃窗重复搬运），
            // 维持 EXISTS 原语义
            requeued = deadLetterStore.requeueReplayed(entity);
        }
        redisTemplate.execute(ackDelScript, List.of(RedisKeys.deadStream(botKey)),
                GROUP, record.getId().getValue());
        // 两级口径（v2.11 步骤 19）：new_total 只在 PG 实际新增行时计数——面板「死信新增」与
        // 告警用它，数字与 PG 行数可对账（演练实测旧口径按次计数，面板 25.1 vs 表 9 行）；
        // 回炉不新增行故不计 new_total；archive_total 记搬运行为（inserted/requeued/exists
        // 分开观测幂等冲突占比与「重放又失败」回炉）
        if (inserted) {
            metrics.count("relay_deadletter_new_total", "botKey", botKey);
        }
        String result = inserted ? "inserted" : requeued ? "requeued" : "exists";
        metrics.count("relay_deadletter_archive_total", "botKey", botKey, "result", result);
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.ARCHIVE.getCode())
                .result(result)
                .botKey(botKey)
                .msgId(entity.getMsgId())
                .messageId(entity.getMessageId())
                .build());
        return true;
    }

    /** PEL 回收：空闲超阈值的 pending 死信 XCLAIM 到本消费者重新归档（镜像 StreamConsumer 主队列回收） */
    private void reclaimPending(String botKey, String deadKey) {
        try {
            PendingMessages pending = redisTemplate.opsForStream().pending(
                    deadKey, GROUP, Range.unbounded(), RECLAIM_COUNT);
            if (pending == null || pending.isEmpty()) {
                return;
            }
            List<RecordId> eligible = new java.util.ArrayList<>();
            for (PendingMessage p : pending) {
                Duration idle = p.getElapsedTimeSinceLastDelivery();
                if (idle != null && idle.compareTo(RECLAIM_MIN_IDLE) >= 0) {
                    eligible.add(p.getId());
                }
            }
            if (eligible.isEmpty()) {
                return;
            }
            List<MapRecord<String, Object, Object>> claimed = redisTemplate.opsForStream().claim(
                    deadKey, GROUP, consumerName, RECLAIM_MIN_IDLE,
                    eligible.toArray(new RecordId[0]));
            for (MapRecord<String, Object, Object> record : claimed) {
                log.info("死信 PEL 回收 botKey={} entry={}", botKey, record.getId().getValue());
                if (!archiveOne(botKey, record)) {
                    return;
                }
            }
        } catch (Exception e) {
            log.warn("死信 PEL 回收失败 botKey={}: {}", botKey, e.getMessage());
        }
    }

    /** retry_count 字段防御解析（外部污染/缺失不得中断整轮搬运） */
    private static int parseRetryCount(Object v) {
        if (v == null) {
            return 0;
        }
        try {
            return Integer.parseInt(String.valueOf(v));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /** XGROUP CREATE（BUSYGROUP 幂等；cause 链判定，见 StreamConsumer.isBusyGroup） */
    private void ensureGroup(String deadKey) {
        try {
            redisTemplate.opsForStream().createGroup(deadKey, ReadOffset.from("0"), GROUP);
        } catch (Exception e) {
            if (!StreamConsumer.isBusyGroup(e)) {
                log.warn("死信消费组创建检查失败 {}: {}", deadKey, e.getMessage());
            }
        }
    }

    /** 从 payload JSON 提取首层字段（避免重复反序列化整个 UnifiedMessage） */
    private static String extractField(String payloadJson, String field) {
        try {
            Map<String, Object> map = MAPPER.readValue(payloadJson, Map.class);
            Object v = map.get(field);
            return v == null ? "" : String.valueOf(v);
        } catch (Exception e) {
            return "";
        }
    }
}
