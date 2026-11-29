package com.relaygate.core.ratelimit;

import com.relaygate.common.RedisKeys;
import com.relaygate.config.RelayProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Redis Lua 令牌桶限流（四级漏斗）。
 * 单聊无 chatId 跳过 chat 层；Redis 异常向上抛出（由降级感知的调用方切换本地桶，见 CompositeRateLimiter）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisTokenBucketRateLimiter {

    /** 令牌桶 Lua：懒填充 + 原子扣减，返回 1=放行 0=超限 */
    static final String TOKEN_BUCKET_LUA = """
            local key = KEYS[1]
            local rate = tonumber(ARGV[1])
            local burst = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local ttl = tonumber(ARGV[4])
            local state = redis.call('HMGET', key, 'tokens', 'ts')
            local tokens = tonumber(state[1])
            local ts = tonumber(state[2])
            if tokens == nil then
                tokens = burst
                ts = now
            end
            if now > ts then
                tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
            end
            if tokens < 1 then
                redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
                redis.call('EXPIRE', key, ttl)
                return 0
            end
            tokens = tokens - 1
            redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
            redis.call('EXPIRE', key, ttl)
            return 1
            """;

    /** 桶键 TTL（秒）：闲置桶自动回收 */
    private static final long BUCKET_TTL_SECONDS = 120;

    /** Redis 脚本（SHA1 缓存由 Spring 负责） */
    private final DefaultRedisScript<Long> script = new DefaultRedisScript<>(TOKEN_BUCKET_LUA, Long.class);

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 限流配置 */
    private final RelayProperties relayProperties;

    /**
     * 按四级漏斗依次检查。
     *
     * @param botKey 机器人标识
     * @param chatId 群 ID（空则跳过 chat 层）
     * @param userId 用户 ID
     * @return 首个超限层级；全过返回 pass
     */
    public RateLimiter.AcquireResult tryAcquire(String botKey, String chatId, String userId) {
        RelayProperties.RateLimit cfg = relayProperties.getRateLimit();
        if (!cfg.isEnabled()) {
            return RateLimiter.AcquireResult.pass();
        }
        // 全局层（跨 bot 单桶：键不含 botKey，防全局上限退化为 per-bot ×N）
        if (!acquire(RedisKeys.rateLimitGlobal(), cfg.getGlobal())) {
            return RateLimiter.AcquireResult.blocked(RateLevel.GLOBAL);
        }
        // bot 层
        if (!acquire(RedisKeys.rateLimit(botKey, RateLevel.BOT.getCode(), botKey), cfg.getBot())) {
            return RateLimiter.AcquireResult.blocked(RateLevel.BOT);
        }
        // chat 层（单聊跳过）
        if (chatId != null && !chatId.isBlank()) {
            if (!acquire(RedisKeys.rateLimit(botKey, RateLevel.CHAT.getCode(), chatId), cfg.getChat())) {
                return RateLimiter.AcquireResult.blocked(RateLevel.CHAT);
            }
        }
        // user 层
        if (!acquire(RedisKeys.rateLimit(botKey, RateLevel.USER.getCode(), userId), cfg.getUser())) {
            return RateLimiter.AcquireResult.blocked(RateLevel.USER);
        }
        return RateLimiter.AcquireResult.pass();
    }

    /** 单桶原子扣减 */
    private boolean acquire(String key, RelayProperties.Rate rate) {
        Long result = redisTemplate.execute(script,
                List.of(key),
                String.valueOf(rate.getRate()),
                String.valueOf(rate.getBurst()),
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(BUCKET_TTL_SECONDS));
        return result != null && result == 1L;
    }
}
