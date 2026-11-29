package com.relaygate.core.ratelimit;

import com.relaygate.config.RelayProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 本地降级令牌桶单测：突发容量封顶 + 时间填充恢复（500/s/实例）。
 */
class LocalFallbackRateLimiterTest {

    @Test
    void burstCappedAtConfiguredRate() {
        RelayProperties properties = new RelayProperties();
        properties.getRateLimit().setLocalFallbackPerInstance(5);
        LocalFallbackRateLimiter limiter = new LocalFallbackRateLimiter(properties);
        // 突发桶容量 = rate（实例配额）：前 5 个放行，第 6 个被拦
        for (int i = 0; i < 5; i++) {
            assertTrue(limiter.tryAcquire(), "第 " + (i + 1) + " 个应放行");
        }
        assertFalse(limiter.tryAcquire(), "超突发容量应拦截");
    }

    @Test
    void refillsOverTime() throws Exception {
        RelayProperties properties = new RelayProperties();
        properties.getRateLimit().setLocalFallbackPerInstance(2);
        LocalFallbackRateLimiter limiter = new LocalFallbackRateLimiter(properties);
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
        // 等 600ms：2/s × 0.6s ≈ 1.2 令牌 → 放行 1 个
        Thread.sleep(600);
        assertTrue(limiter.tryAcquire());
    }

    @Test
    void disabledRateLimitPassesAll() {
        RelayProperties properties = new RelayProperties();
        properties.getRateLimit().setLocalFallbackPerInstance(1000);
        LocalFallbackRateLimiter limiter = new LocalFallbackRateLimiter(properties);
        for (int i = 0; i < 1000; i++) {
            assertTrue(limiter.tryAcquire());
        }
    }
}
