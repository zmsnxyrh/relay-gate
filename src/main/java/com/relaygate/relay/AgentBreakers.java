package com.relaygate.relay;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * agent 熔断注册中心（per-bot）。
 *
 * <p><b>2026-11-18 Redis 全停演练暴露的配置缺陷</b>：
 * 原配置只设 failureRate/slidingWindow/waitDuration，漏设 minimumNumberOfCalls——
 * Resilience4j 默认 100 次 &gt; 滑动窗口 20，<b>正常流量下失败率永远不满足计算条件，熔断形同虚设</b>；
 * 演练中熔断之所以最终打开，是 WAL 重放死循环（Bug A）每小时灌入 100+ 次调用才凑满阈值。
 * 另默认 automaticTransitionFromOpenToHalfOpen=false 时 OPEN→HALF_OPEN 依赖新调用触发，
 * 零流量 bot 会悬置 OPEN——演练中 15h+ 不自愈且无从观测。现显式化全部关键参数，
 * 并由 {@link BreakerObservability} 提供 state 指标与 /actuator/circuitbreakers 观测。</p>
 */
@Configuration
public class AgentBreakers {

    /** 熔断名前缀（per-bot：wb-{botKey}） */
    public static final String PREFIX = "wb-";

    /** 失败率阈值（%） */
    static final float FAILURE_RATE_THRESHOLD = 50f;

    /** 滑动窗口（次） */
    static final int SLIDING_WINDOW_SIZE = 20;

    /** 失败率计算最小样本数：≤ 消费侧重试风暴规模（3 次重试 × ~2 条消息即触发评估） */
    static final int MINIMUM_NUMBER_OF_CALLS = 5;

    /** 半开态试验调用数（对齐消费侧 1 条消息 3 次重试的节奏，3 次即裁决） */
    static final int PERMITTED_CALLS_IN_HALF_OPEN = 3;

    /** OPEN 等待时长（秒）——到期自动转半开试验 */
    static final Duration WAIT_DURATION_IN_OPEN = Duration.ofSeconds(30);

    /**
     * 构建熔断配置（waitDuration 参数化供单测加速自愈验证，生产恒 30s）。
     *
     * @param waitDurationInOpen OPEN 态等待时长
     */
    public static CircuitBreakerConfig config(Duration waitDurationInOpen) {
        return CircuitBreakerConfig.custom()
                .failureRateThreshold(FAILURE_RATE_THRESHOLD)
                .slidingWindowSize(SLIDING_WINDOW_SIZE)
                .minimumNumberOfCalls(MINIMUM_NUMBER_OF_CALLS)
                .permittedNumberOfCallsInHalfOpenState(PERMITTED_CALLS_IN_HALF_OPEN)
                .waitDurationInOpenState(waitDurationInOpen)
                // 零流量 bot 也自动 OPEN→HALF_OPEN：不依赖新调用触发，消除「OPEN 悬置至人工重启」
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();
    }

    /** 注册中心 bean（AgentClientImpl 投递 / BreakerObservability 观测共用同一实例） */
    @Bean
    CircuitBreakerRegistry agentBreakerRegistry() {
        return CircuitBreakerRegistry.of(config(WAIT_DURATION_IN_OPEN));
    }
}
