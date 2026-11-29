package com.relaygate.relay;

import com.relaygate.common.metrics.RelayMetrics;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 熔断可观测性回归（v2.11 步骤 19）：
 * state gauge（0/1/2）+ /actuator/circuitbreakers 快照 + 事件缓冲（状态迁移含失败率）。
 */
class BreakerObservabilityTest {

    private SimpleMeterRegistry meterRegistry;
    private CircuitBreakerRegistry breakerRegistry;
    private BreakerObservability observability;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        breakerRegistry = CircuitBreakerRegistry.of(AgentBreakers.config(Duration.ofMillis(300)));
        observability = new BreakerObservability(breakerRegistry, new RelayMetrics(meterRegistry));
        observability.subscribeEvents();   // 手动触发 @PostConstruct（纯单测不启 Spring）
    }

    private void failNTimes(CircuitBreaker cb, int n) {
        for (int i = 0; i < n; i++) {
            try {
                cb.executeCallable(() -> { throw new RuntimeException("boom"); });
            } catch (Exception e) {
                // 计入失败统计
            }
        }
    }

    @Test
    void stateGaugeReflectsBreakerLifecycle() {
        CircuitBreaker cb = breakerRegistry.circuitBreaker(AgentBreakers.PREFIX + "demo");
        observability.publishStates();
        assertEquals(0d, gauge("demo"), "CLOSED=0");

        failNTimes(cb, AgentBreakers.MINIMUM_NUMBER_OF_CALLS);
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());
        observability.publishStates();
        assertEquals(2d, gauge("demo"), "OPEN=2（演练 15h+ 无观测的修复点）");
    }

    @Test
    void breakerSnapshotsExposeNameBotKeyAndCounts() {
        CircuitBreaker cb = breakerRegistry.circuitBreaker(AgentBreakers.PREFIX + "demo");
        failNTimes(cb, 1);
        var snapshots = observability.breakerSnapshots();
        assertEquals(1, snapshots.size());
        Map<String, Object> row = snapshots.get(0);
        assertEquals("wb-demo", row.get("name"));
        assertEquals("demo", row.get("botKey"));
        assertEquals("CLOSED", row.get("state"));
        assertEquals(1, ((Number) row.get("numberOfFailedCalls")).intValue());
    }

    @Test
    void recentEventsBufferedCappedAndFiltered() {
        CircuitBreaker cb = breakerRegistry.circuitBreaker(AgentBreakers.PREFIX + "demo");
        // 先开熔断：状态迁移事件带迁移方向（复盘「打开后是否发生过半开试验」的核心字段）
        failNTimes(cb, AgentBreakers.MINIMUM_NUMBER_OF_CALLS);
        var transitions = observability.recentEvents("wb-demo", 100).stream()
                .filter(e -> "STATE_TRANSITION".equals(e.get("eventType"))).toList();
        assertFalse(transitions.isEmpty(), "风暴后必有 CLOSED→OPEN 迁移事件");
        assertEquals("CLOSED_TO_OPEN", transitions.get(0).get("stateTransition"));
        // 按 breaker 名过滤：非目标名不出现
        assertTrue(observability.recentEvents("wb-other", 100).isEmpty());

        // 灌满缓冲：环形封顶丢弃最旧（迁移事件被挤出属预期——观测窗口为近端）
        failNTimes(cb, BreakerObservability.EVENT_BUFFER_SIZE + 60);
        var events = observability.recentEvents(null, Integer.MAX_VALUE);
        assertEquals(BreakerObservability.EVENT_BUFFER_SIZE, events.size(), "环形缓冲封顶丢弃最旧");
    }

    private double gauge(String botKey) {
        return meterRegistry.get("relay_agent_breaker_state").tag("botKey", botKey).gauge().value();
    }
}
