package com.relaygate.sender;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.audit.AuditLogger;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * token 管理异常分类回归（2026-11-17 审查发现）：
 * 企微 gettoken 的 HTTP/网络故障必须归 TOKEN_UNAVAILABLE，不得冒到 catch-all 被
 * markRedisDown 误判为 Redis 故障——一次企微抖动会把整个服务切降级（回调改走 WAL）。
 */
class AccessTokenManagerTest {

    private StringRedisTemplate redisTemplate;
    private ValueOperations<String, String> valueOps;
    private DegradedState degradedState;
    private BotRuntimeConfig bot;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        degradedState = new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
        bot = new BotRuntimeConfig("demo", BotType.APP, "ww-corp", "1000002",
                "secret", "token", "aes-key", com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
                "http://agent-svc", "agent-key",
                Set.of("text"), false, null, Map.of(), Map.of(), true);
    }

    /** 注入 gettoken 响应（null = 模拟 HTTP/网络故障） */
    private AccessTokenManager managerWithBody(String body) {
        return new AccessTokenManager(redisTemplate, degradedState) {
            @Override
            String fetchTokenBody(BotRuntimeConfig bot) {
                if (body == null) {
                    throw new RuntimeException("Connection refused");
                }
                return body;
            }
        };
    }

    @Test
    void wecomHttpFailureIsTokenUnavailableNotDegrade() {
        when(valueOps.get(anyString())).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        RelayException e = assertThrows(RelayException.class,
                () -> managerWithBody(null).getToken(bot));
        assertEquals(ErrorCode.TOKEN_UNAVAILABLE, e.getErrorCode(), "企微网络故障 ≠ Redis 故障");
        assertTrue(degradedState.isRedisHealthy(), "不得触发降级（误降级会让回调全量改走 WAL）");
    }

    @Test
    void wecomErrcodeIsTokenUnavailable() {
        when(valueOps.get(anyString())).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        RelayException e = assertThrows(RelayException.class,
                () -> managerWithBody("{\"errcode\":40014,\"errmsg\":\"invalid appsecret\"}").getToken(bot));
        assertEquals(ErrorCode.TOKEN_UNAVAILABLE, e.getErrorCode());
        assertTrue(degradedState.isRedisHealthy());
    }

    @Test
    void redisCacheWriteFailureDegrades() {
        when(valueOps.get(anyString())).thenReturn(null);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        org.mockito.Mockito.doThrow(new RuntimeException("Unable to connect to Redis"))
                .when(valueOps).set(anyString(), anyString(), any(Duration.class));
        RelayException e = assertThrows(RelayException.class,
                () -> managerWithBody("{\"errcode\":0,\"access_token\":\"tok\",\"expires_in\":7200}").getToken(bot));
        assertEquals(ErrorCode.DEGRADED, e.getErrorCode(), "Redis 写缓存故障才是降级语义");
        assertFalse(degradedState.isRedisHealthy());
    }

    @Test
    void cachedTokenShortCircuit() {
        when(valueOps.get(eq("relay:token:demo"))).thenReturn("cached-tok");
        assertEquals("cached-tok", managerWithBody("unused").getToken(bot));
    }
}
