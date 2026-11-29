package com.relaygate.relay;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * GET /actuator/circuitbreakers —— agent per-bot 熔断状态快照
 * （v2.11 步骤 19 观测缺口：演练中熔断 15h+ 不自愈且端点 404 无从观测）。
 *
 * <p>自研轻量端点而非引 resilience4j-spring-boot3 集成包（pom 既有决策：仅编程式 CircuitBreaker）；
 * 若将来引入集成包须二选一，防端点 id 冲突。</p>
 */
@Component
@Endpoint(id = "circuitbreakers")
public class CircuitBreakersEndpoint {

    /** 观测组件 */
    private final BreakerObservability observability;

    public CircuitBreakersEndpoint(BreakerObservability observability) {
        this.observability = observability;
    }

    /** 全部 breaker 状态与关键计数（name/botKey/state/failureRate/成功/失败/拒绝次数） */
    @ReadOperation
    public List<Map<String, Object>> breakers() {
        return observability.breakerSnapshots();
    }
}
