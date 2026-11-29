package com.relaygate.longconn;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 选主状态机单测（fake Redis）：抢主/续期/冻结/让主语义。
 */
@ExtendWith(MockitoExtension.class)
class WsLeaderElectorTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    private final AtomicInteger acquired = new AtomicInteger();
    private final AtomicInteger lost = new AtomicInteger();
    private final AtomicInteger frozen = new AtomicInteger();
    private final AtomicReference<String> lastLostResult = new AtomicReference<>();

    private WsLeaderElector elector;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOps);
        elector = new WsLeaderElector("demo", "instance-a", redisTemplate,
                Duration.ofSeconds(15), new WsLeaderElector.Callback() {
            @Override
            public void onAcquired() {
                acquired.incrementAndGet();
            }

            @Override
            public void onLost(String reason, String result) {
                lost.incrementAndGet();
                lastLostResult.set(result);
            }

            @Override
            public void onFrozen() {
                frozen.incrementAndGet();
            }
        });
    }

    @Test
    void followerAcquiresOnSetnxSuccess() {
        when(valueOps.setIfAbsent(anyString(), eq("instance-a"), any(Duration.class))).thenReturn(true);
        elector.tick();
        assertEquals(WsLeaderElector.Role.LEADER, elector.role());
        assertEquals(1, acquired.get());
    }

    @Test
    void followerStaysQuietWhenAnotherHoldsLease() {
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(false);
        elector.tick();
        assertEquals(WsLeaderElector.Role.FOLLOWER, elector.role());
        assertEquals(0, acquired.get());
    }

    @Test
    void followerSilentOnRedisFailure() {
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new RuntimeException("Unable to connect to Redis"));
        elector.tick();   // 不抛异常、不抢主（备侧静默不连）
        assertEquals(WsLeaderElector.Role.FOLLOWER, elector.role());
        assertEquals(0, acquired.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void leaderRenewsAndStaysLeader() {
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(1L);
        elector.tick();
        assertTrue(elector.isLeader());
        assertEquals(0, lost.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void leaderYieldsWhenLeaseTakenOver() {
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(0L);
        elector.tick();
        assertEquals(WsLeaderElector.Role.FOLLOWER, elector.role());
        assertEquals(1, lost.get());
        assertEquals("lost", lastLostResult.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void leaderFreezesOnRedisFailureAndRecovers() {
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenThrow(new RuntimeException("Unable to connect to Redis"))
                .thenReturn(1L);
        elector.tick();
        assertEquals(WsLeaderElector.Role.FROZEN, elector.role());
        assertEquals(1, frozen.get());
        assertTrue(elector.isLeader());   // 冻结仍持主（保持连接不主动断）
        elector.tick();   // Redis 恢复 → 收敛回 LEADER
        assertEquals(WsLeaderElector.Role.LEADER, elector.role());
        assertEquals(0, lost.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void forceYieldReleasesLeaseWithKickedResult() {
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(1L);
        elector.forceYield();
        assertEquals(WsLeaderElector.Role.FOLLOWER, elector.role());
        assertEquals("kicked", lastLostResult.get());
        // release 校验 value：执行了释放脚本
        verify(redisTemplate).execute(any(RedisScript.class), eq(List.of("relay:wsleader:demo")),
                eq("instance-a"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void unhealthyYieldReleasesLeaseWithUnhealthyResult() {
        //  后补：到 Redis 正常但企微持续不通 → 主动让主（Lua 校验 value 后 DEL）
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(1L);
        elector.unhealthyYield();
        assertEquals(WsLeaderElector.Role.FOLLOWER, elector.role());
        assertEquals("unhealthy", lastLostResult.get());
        verify(redisTemplate).execute(any(RedisScript.class), eq(List.of("relay:wsleader:demo")),
                eq("instance-a"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void unhealthyYieldNoOpWhenFrozen() {
        // 边界：FROZEN（Redis 不通）不让主——冻结语义是保持不动，与让主规则不冲突
        becomeLeader();
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenThrow(new RuntimeException("redis down"));
        elector.tick();
        assertEquals(WsLeaderElector.Role.FROZEN, elector.role());
        elector.unhealthyYield();
        assertEquals(WsLeaderElector.Role.FROZEN, elector.role());
        assertEquals(0, lost.get());
    }

    @Test
    void gracefulReleaseNoOpForFollower() {
        elector.gracefulRelease();
        assertEquals(0, lost.get());
        verify(redisTemplate, never()).execute(any(RedisScript.class), anyList(), any(), any());
    }

    private void becomeLeader() {
        when(valueOps.setIfAbsent(anyString(), eq("instance-a"), any(Duration.class))).thenReturn(true);
        elector.tick();
    }
}
