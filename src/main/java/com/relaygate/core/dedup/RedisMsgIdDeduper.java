package com.relaygate.core.dedup;

import com.relaygate.common.RedisKeys;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Redis 去重实现：relay:dedup:{botKey}:{msgid}，TTL 10min；查询 fail-open。
 * 降级态直接 fail-open 跳过 Redis 调用（否则每条消息都挨一次连接异常超时惩罚，
 * 拖垮 5s ACK 窗口——实测验证过的坑）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisMsgIdDeduper implements MsgIdDeduper {

    /** 去重键 TTL（企微重试窗口 ~15s + 余量） */
    static final Duration DEDUP_TTL = Duration.ofMinutes(10);

    /** Redis 操作模板 */
    private final org.springframework.data.redis.core.StringRedisTemplate redisTemplate;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 指标出口 */
    private final RelayMetrics metrics;

    @Override
    public boolean isDuplicate(String botKey, String msgId) {
        if (!degradedState.isRedisHealthy()) {
            // 已知降级：fail-open 不碰 Redis（并发重复窗口由 agent 幂等兜底）
            return false;
        }
        String key = RedisKeys.dedup(botKey, msgId);
        try {
            Boolean exists = redisTemplate.hasKey(key);
            return Boolean.TRUE.equals(exists);
        } catch (Exception e) {
            // fail-open：Redis 异常视为未重复，继续降级入队，消息才能进 WAL
            log.warn("去重查询失败 fail-open 视为未重复 key={}: {}", key, e.getMessage());
            metrics.count("relay_dedup_query_fail_total");
            return false;
        }
    }

    @Override
    public void markProcessed(String botKey, String msgId) {
        if (!degradedState.isRedisHealthy()) {
            // 与 isDuplicate 对称：降级期不碰 Redis——enqueue 刚挨过 XADD 命令超时（2s），
            // 置位再挨 2s 会把 ACK 推到企微 5s 窗口边缘；跳过仅丢去重键，重复由 agent 幂等兜底
            return;
        }
        String key = RedisKeys.dedup(botKey, msgId);
        try {
            redisTemplate.opsForValue().setIfAbsent(key, "1", DEDUP_TTL);
        } catch (Exception e) {
            // 置位失败不阻塞 ACK：并发重复投递由 agent 幂等兜底（at-least-once 范围内）
            log.warn("去重键置位失败（不阻塞 ACK）key={}: {}", key, e.getMessage());
            metrics.count("relay_dedup_mark_fail_total");
        }
    }
}
