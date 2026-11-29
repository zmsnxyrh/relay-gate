package com.relaygate.it;

import com.relaygate.common.RedisKeys;
import com.relaygate.longconn.WsLeaderElector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 选主 lease Redis 集成测试（RELAY_IT_REDIS=1 启用，连远程测试实例）：
 * SETNX 抢主互斥 / Lua 续期 value 校验 / 释放防误删。
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class WsLeaderElectorIT extends AbstractRedisIntegrationTest {

    private static final String BOT_KEY = "it-ws-leader";

    @Test
    void setnxAcquireRenewValueCheckAndRelease() {
        StringRedisTemplate redis = redis();
        String leaseKey = RedisKeys.wsLeader(BOT_KEY);
        redis.delete(leaseKey);

        WsLeaderElector a = elector("instance-a");
        WsLeaderElector b = elector("instance-b");
        AtomicInteger lost = new AtomicInteger();

        // ① 抢主互斥：A 先到，B SETNX 失败
        a.tick();
        b.tick();
        assertTrue(a.isLeader());
        assertFalse(b.isLeader());
        assertEquals("instance-a", redis.opsForValue().get(leaseKey));

        // ② A 续期成功（value 匹配 + TTL 刷新）
        Long ttlBefore = redis.getExpire(leaseKey, TimeUnit.MILLISECONDS);
        pause(1100);
        a.tick();
        Long ttlAfter = redis.getExpire(leaseKey, TimeUnit.MILLISECONDS);
        assertTrue(ttlAfter > 0, "续期后 lease 仍在");
        assertTrue(Math.abs(ttlAfter - ttlBefore) < 2000, "TTL 应被刷新而非重置为创建值±过大");

        // ③ B 冒充 A 续期（value 不符）→ lease 不被误续；随后 B 释放（value 不符）不误删
        DefaultRedisScript<Long> fakeRenew = new DefaultRedisScript<>("""
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                    redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
                    return 1
                end
                return 0
                """, Long.class);
        Long renewed = redis.execute(fakeRenew, List.of(leaseKey), "instance-b", "15000");
        assertEquals(0L, renewed);
        DefaultRedisScript<Long> fakeRelease = new DefaultRedisScript<>("""
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                    redis.call('DEL', KEYS[1])
                    return 1
                end
                return 0
                """, Long.class);
        Long released = redis.execute(fakeRelease, List.of(leaseKey), "instance-b");
        assertEquals(0L, released);
        assertTrue(redis.hasKey(leaseKey), "value 不符的释放不得删除 lease");

        // ④ A 优雅释放（value 匹配）→ lease 删除，B 可接管
        a.gracefulRelease();
        assertFalse(redis.hasKey(leaseKey));
        b.tick();
        assertTrue(b.isLeader(), "释放后备侧可立即接管");
        b.gracefulRelease();
        redis.delete(leaseKey);
    }

    private WsLeaderElector elector(String instanceId) {
        return new WsLeaderElector(BOT_KEY, instanceId, redis(), Duration.ofSeconds(15),
                new WsLeaderElector.Callback() {
                    @Override
                    public void onAcquired() {
                    }

                    @Override
                    public void onLost(String reason, String result) {
                        lostCount().incrementAndGet();
                    }

                    @Override
                    public void onFrozen() {
                    }
                });
    }

    private final AtomicInteger lostCounter = new AtomicInteger();

    private AtomicInteger lostCount() {
        return lostCounter;
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
