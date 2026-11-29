package com.relaygate.core.ratelimit;

import com.relaygate.config.RelayProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 降级期本地内存令牌桶（500/s/实例 封顶）。
 * 仅在 Redis 不可用期间由 {@link CompositeRateLimiter} 切入；单实例维度，不区分层级。
 * 桶初始即满（burst = 实例配额），微秒精度整形。
 */
@Slf4j
@Component
public class LocalFallbackRateLimiter {

    /** 限流配置 */
    private final RelayProperties relayProperties;

    /** 桶内令牌（微秒精度：1 令牌 = 1,000,000） */
    private final AtomicLong tokensMicros = new AtomicLong();

    /** 上次填充时间戳（毫秒） */
    private volatile long lastRefillMillis = System.currentTimeMillis();

    public LocalFallbackRateLimiter(RelayProperties relayProperties) {
        this.relayProperties = relayProperties;
        this.tokensMicros.set(perInstance() * 1_000_000L);
    }

    /**
     * 本地桶扣减（synchronized 简化并发；降级期单实例 500/s 量级足够）。
     *
     * @return true = 放行
     */
    public synchronized boolean tryAcquire() {
        long now = System.currentTimeMillis();
        long perInstance = perInstance();
        if (now > lastRefillMillis) {
            long add = (now - lastRefillMillis) * 1000L * perInstance;
            long next = Math.min(perInstance * 1_000_000L, tokensMicros.get() + add);
            tokensMicros.set(next);
            lastRefillMillis = now;
        }
        if (tokensMicros.get() >= 1_000_000L) {
            tokensMicros.addAndGet(-1_000_000L);
            return true;
        }
        return false;
    }

    private long perInstance() {
        return Math.max(1, relayProperties.getRateLimit().getLocalFallbackPerInstance());
    }
}
