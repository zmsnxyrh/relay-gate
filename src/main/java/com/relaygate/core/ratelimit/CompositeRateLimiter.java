package com.relaygate.core.ratelimit;

import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * 降级感知限流器：Redis 健康走四级 Lua 桶；Redis 异常/降级期切本地桶并传播降级标记。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CompositeRateLimiter implements RateLimiter {

    /** Redis 四级桶 */
    private final RedisTokenBucketRateLimiter redisRateLimiter;

    /** 本地降级桶 */
    private final LocalFallbackRateLimiter localFallbackRateLimiter;

    /** 降级状态机 */
    private final DegradedState degradedState;

    @Override
    public AcquireResult tryAcquire(String botKey, String chatId, String userId) {
        if (!degradedState.isRedisHealthy()) {
            return localTryAcquire();
        }
        try {
            return redisRateLimiter.tryAcquire(botKey, chatId, userId);
        } catch (Exception e) {
            // Redis 异常与不可用同等对待：标记降级并立即切本地桶（本条消息不丢）
            degradedState.markRedisDown("限流调用异常: " + e.getMessage());
            return localTryAcquire();
        }
    }

    private AcquireResult localTryAcquire() {
        return localFallbackRateLimiter.tryAcquire()
                ? AcquireResult.pass()
                : AcquireResult.blocked(RateLevel.GLOBAL);
    }
}
