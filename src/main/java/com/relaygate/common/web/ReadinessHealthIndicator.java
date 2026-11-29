package com.relaygate.common.web;

import com.relaygate.wal.DegradedState;
import com.relaygate.wal.WalWriter;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * 就绪探针判据：「Redis 可用 或 WAL 可写」——Redis 故障是降级模式合法状态，
 * 正是 WAL 最需要接住流量的时刻，不能因 Redis 摘流量（回调进不来 → WAL 无从写入 → 丢消息红线）。
 * 存活探针恒 UP（默认，不含 Redis/WAL：重启丢 WAL）。
 */
@Component
@RequiredArgsConstructor
public class ReadinessHealthIndicator implements HealthIndicator {

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** WAL 写入器 */
    private final WalWriter walWriter;

    @Override
    public Health health() {
        boolean redisHealthy = degradedState.isRedisHealthy();
        boolean walWritable = walWriter.isWritable();
        if (redisHealthy || walWritable) {
            return Health.up()
                    .withDetail("redis", redisHealthy ? "up" : "down(degraded)")
                    .withDetail("wal", walWritable ? "writable" : "not-writable")
                    .build();
        }
        // Redis 与 WAL 均不可用：继续 ACK 会丢消息，摘流量交给企微重试
        return Health.down()
                .withDetail("redis", "down")
                .withDetail("wal", "not-writable")
                .build();
    }
}
