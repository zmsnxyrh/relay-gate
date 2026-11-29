package com.relaygate.relay;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * GET /actuator/circuitbreakerevents?breakerName=wb-demo&amp;limit=100 —— 近端熔断事件（环形缓冲 200 条）。
 * 状态迁移事件含迁移方向与迁移时失败率，用于复盘「打开后是否发生过半开试验」类问题
 * （v2.11 步骤 19：演练 15h+ 不自愈因无事件观测无法定界）。
 */
@Component
@Endpoint(id = "circuitbreakerevents")
public class CircuitBreakerEventsEndpoint {

    /** 观测组件 */
    private final BreakerObservability observability;

    public CircuitBreakerEventsEndpoint(BreakerObservability observability) {
        this.observability = observability;
    }

    /**
     * 近端事件（新→旧）。
     *
     * @param breakerName 可选：按熔断名过滤（如 wb-demo-smart）；缺省全量
     * @param limit       可选：条数上限（缺省 100，封顶 200；无 @Nullable 会被 actuator 判必填→无参 400）
     */
    @ReadOperation
    public List<Map<String, Object>> events(@Nullable String breakerName, @Nullable Integer limit) {
        return observability.recentEvents(breakerName, limit == null ? 100 : limit);
    }
}
