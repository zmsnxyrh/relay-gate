package com.relaygate.it;

import com.relaygate.core.ratelimit.RateLevel;
import com.relaygate.core.ratelimit.RateLimiter;
import com.relaygate.core.ratelimit.RedisTokenBucketRateLimiter;
import com.relaygate.config.RelayProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Lua 令牌桶 Redis 集成冒烟（连远程测试实例；键加 it: 前缀用毕清理）。
 */
class RedisRateLimiterIT extends AbstractRedisIntegrationTest {

    /** 被测（低配额便于验证） */
    private RedisTokenBucketRateLimiter limiter;

    @BeforeEach
    void setUp() {
        RelayProperties properties = new RelayProperties();
        properties.getRateLimit().setUser(new RelayProperties.Rate(1, 2));   // 1/s burst 2
        properties.getRateLimit().setBot(new RelayProperties.Rate(100, 200));
        properties.getRateLimit().setGlobal(new RelayProperties.Rate(500, 1000));
        properties.getRateLimit().setChat(new RelayProperties.Rate(10, 20));
        limiter = new RedisTokenBucketRateLimiter(redis(), properties);
        // 清理本测试将写入的桶键（与 RedisKeys.rateLimit/rateLimitGlobal 生成格式一致）
        StringRedisTemplate template = redis();
        List.of("relay:rl:global:all", "relay:rl:it-bot:bot:it-bot",
                "relay:rl:it-bot:chat:it-chat", "relay:rl:it-bot:user:it-user",
                "relay:rl:it-bot:user:it-user2")
                .forEach(template::delete);
    }

    @Test
    void userLayerBlocksAfterBurst() throws Exception {
        // 群聊消息走四级：global/bot/chat 先过（配额大），user 层 burst=2 → 第 3 条被拦
        RateLimiter.AcquireResult first = limiter.tryAcquire("it-bot", "it-chat", "it-user");
        RateLimiter.AcquireResult second = limiter.tryAcquire("it-bot", "it-chat", "it-user");
        RateLimiter.AcquireResult third = limiter.tryAcquire("it-bot", "it-chat", "it-user");
        assertTrue(first.allowed());
        assertTrue(second.allowed());
        assertEquals(RateLevel.USER, third.exceededLayer());
        // 1/s 填充：等 1.1s 后恢复 1 令牌
        Thread.sleep(Duration.ofMillis(1100));
        assertTrue(limiter.tryAcquire("it-bot", "it-chat", "it-user").allowed());
    }

    @Test
    void singleChatSkipsChatLayer() {
        // 单聊（chatId 空）：跳过 chat 层不报错，仍落 user 层判定
        RateLimiter.AcquireResult result = limiter.tryAcquire("it-bot", "", "it-user2");
        assertTrue(result.allowed());
    }
}
