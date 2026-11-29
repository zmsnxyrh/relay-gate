package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.wal.DegradedState;
import com.relaygate.wal.WalWriter;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.output.IntegerOutput;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 入队实现：XADD 主队列；降级（Redis 异常/不可用）或高水位分流时写 WAL。
 *
 * <p>高水位：XLEN ≥ maxLength×80% 即停止该 bot 的 XADD（新消息走 WAL），
 * MAXLEN 修剪永不触发（修剪不感知消费进度，触顶即丢未投递消息——红线）；
 * 积压消化至低水位由 {@link com.relaygate.wal.WalReplayer} 恢复直写。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisMessageProducer implements MessageProducer {

    /** stream 条目字段名（payload=消息 JSON） */
    static final String FIELD_PAYLOAD = "payload";

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 配置 */
    private final RelayProperties relayProperties;

    /** WAL 写入器 */
    private final WalWriter walWriter;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 投递ID索引 */
    private final MessageIdIndex messageIdIndex;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** 已停止直写的 bot（高水位分流态；恢复由 WalReplayer 探测） */
    private final Set<String> haltedBots = ConcurrentHashMap.newKeySet();

    @Override
    public EnqueueResult enqueue(UnifiedMessage message) {
        if (!degradedState.isRedisHealthy()) {
            return enqueueWal(message, "redis_down");
        }
        if (haltedBots.contains(message.botKey())) {
            return enqueueWal(message, "high_watermark");
        }
        try {
            String streamKey = RedisKeys.mainStream(message.botKey());
            long xlen = currentLength(streamKey);
            long highWatermark = highWatermark();
            if (xlen >= highWatermark) {
                haltedBots.add(message.botKey());
                log.warn("bot={} 积压 {} 达高水位 {}，停止 XADD 新消息走 WAL", message.botKey(), xlen, highWatermark);
                metrics.count("relay_hwm_divert_total", "botKey", message.botKey());
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.ACK.getCode())
                        .result("hwm_divert")
                        .botKey(message.botKey())
                        .msgId(message.msgId())
                        .messageId(message.messageId())
                        .context(Map.of("xlen", String.valueOf(xlen)))
                        .build());
                return enqueueWal(message, "high_watermark");
            }
            String payload = MAPPER.writeValueAsString(message);
            RecordId recordId = redisTemplate.opsForStream().add(
                    StreamRecords.newRecord()
                            .in(streamKey)
                            .ofMap(Map.of(FIELD_PAYLOAD, payload)));
            // v2.8  必选：XADD 后 WAIT 副本确认才 ACK——关闭哨兵切换复制尾窗
            // （XADD 成功已 ACK 但复制在途未达副本 → kill -9 主节点 → 副本提升、旧主重启全量重同步
            //  弃自身 AOF 尾部 = 已 ACK 消息真丢；该窗异步复制固有，须每条目级 WAIT 关闭）。
            // 超时/异常按成功处理：消息已落主节点 AOF always，不回退重试（防拖垮 5s ACK 窗口）。
            waitForReplication();
            // 寻址索引（send/append 反查 botKey+responseUrl；best-effort）
            messageIdIndex.store(message);
            metrics.count("relay_xadd_total", "botKey", message.botKey());
            return new EnqueueResult(false, recordId.getValue());
        } catch (Exception e) {
            // XADD 异常（连接错误/超时/OOM）与 Redis 不可用同等对待，一律降级走 WAL
            degradedState.markRedisDown("XADD 异常: " + e.getMessage());
            return enqueueWal(message, "xadd_error");
        }
    }

    /**
     * 当前直写是否被高水位拦停（供重放触发判定）。
     *
     * @param botKey 机器人标识
     */
    public boolean isHalted(String botKey) {
        return haltedBots.contains(botKey);
    }

    /** 恢复直写（低水位探测通过后由 WalReplayer 调用） */
    public void resume(String botKey) {
        haltedBots.remove(botKey);
    }

    /** 主队列当前长度（XLEN；异常返回 -1 视为不可判） */
    public long streamLength(String botKey) {
        try {
            return currentLength(RedisKeys.mainStream(botKey));
        } catch (Exception e) {
            return -1;
        }
    }

    /** 高水位阈值（MAXLEN × 比例） */
    public long highWatermark() {
        return (long) (relayProperties.getQueue().getMaxLength() * relayProperties.getQueue().getHighWatermarkRatio());
    }

    /**
     * XADD 后 WAIT 副本确认：不足额/超时/异常一律按成功处理（XADD 已成功、
     * 主节点 AOF always 已落盘），仅记指标/日志——副本侧 AOF always + WAIT 共同关闭
     * 「主从同崩 <1s fsync 残余窗」与「哨兵切换复制尾窗」。
     */
    private void waitForReplication() {
        int replicas = relayProperties.getQueue().getWaitReplicas();
        if (replicas <= 0) {
            return;   // 显式关闭（仅单节点本地联调）
        }
        try {
            // 前提：Redis WAIT 按「当前客户端会话」统计副本确认——
            // XADD 与 WAIT 必须经同一连接。应用侧靠 Lettuce 默认共享原生连接（shareNativeConnection）
            // 成立；禁启 spring.data.redis.lettuce.pool（池化=每操作借还连接，XADD 与 WAIT 不再同会话、
            // WAIT 结果不可靠），启动自检见 WaitPreconditionCheck。若将来自定义连接工厂关闭共享连接，
            // WAIT 亦将失效且无告警。
            // spring-data-redis 3.5 未封装 WAIT：经 LettuceConnection.execute 按命令名透传。
            // 必须显式 IntegerOutput——默认 TypeHints 对未知命令给 ByteArrayOutput，
            // 其不处理 RESP integer 响应会在解码时抛异常导致 WAIT 形同虚设。
            Long acked = redisTemplate.execute((RedisCallback<Long>) conn -> {
                if (!(conn instanceof LettuceConnection lettuce)) {
                    return null;   // 非 Lettuce 连接（单测 fake）：跳过，按未足额口径处理
                }
                Object r = lettuce.execute("WAIT",
                        new IntegerOutput(ByteArrayCodec.INSTANCE),
                        String.valueOf(replicas).getBytes(StandardCharsets.US_ASCII),
                        String.valueOf(relayProperties.getQueue().getWaitTimeoutMillis())
                                .getBytes(StandardCharsets.US_ASCII));
                return (r instanceof Number n) ? n.longValue() : null;
            });
            if (acked == null || acked < replicas) {
                metrics.count("relay_wait_timeout_total");
                log.debug("WAIT {} 副本确认未足额（acked={}），按成功处理（主 AOF always 已落）",
                        replicas, acked);
            }
        } catch (Exception e) {
            log.warn("WAIT 副本确认异常（按成功处理，XADD 已成功）: {}", e.getMessage());
        }
    }

    /** 低水位阈值 */
    public long lowWatermark() {
        return relayProperties.getQueue().getLowWatermark();
    }

    /** WAL 降级路径：fsync 完成才返回（消息安全落盘，照样 ACK） */
    private EnqueueResult enqueueWal(UnifiedMessage message, String cause) {
        String seq = walWriter.append(message);   // 失败抛 WAL_WRITE_FAILED → 500 → 企微重试
        metrics.count("relay_wal_enqueue_total", "cause", cause);
        return new EnqueueResult(true, seq);
    }

    /** XLEN（异常上抛由调用方决定语义） */
    private long currentLength(String streamKey) {
        Long len = redisTemplate.opsForStream().size(streamKey);
        return len == null ? 0 : len;
    }
}
