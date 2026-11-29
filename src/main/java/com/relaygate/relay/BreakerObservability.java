package com.relaygate.relay;

import com.relaygate.common.metrics.RelayMetrics;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.stream.Collectors;

/**
 * agent 熔断可观测性（v2.11 步骤 19 观测缺口修复）：
 * 演练中熔断 15h+ 不自愈且无人知晓——/actuator/circuitbreakers 404（未引 spring-boot3 集成包，
 * 端点类不在 classpath）、无 state 指标。本组件补三件事：
 *
 * <p>① per-bot 状态 gauge {@code relay_agent_breaker_state{botKey}}（0=闭合 1=半开 2=打开），
 * 供 Grafana 面板与告警；② 近端事件环形缓冲（200 条，状态迁移/成功/失败/拒绝），
 * 经 /actuator/circuitbreakerevents 暴露；③ 状态快照查询，经 /actuator/circuitbreakers 暴露。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BreakerObservability {

    /** 事件缓冲上限（环形丢弃最旧） */
    static final int EVENT_BUFFER_SIZE = 200;

    /** 熔断注册中心 */
    private final CircuitBreakerRegistry registry;

    /** 指标出口 */
    private final RelayMetrics metrics;

    /** 近端事件缓冲（最旧在头；add/remove 均在锁内，快照无锁复制） */
    private final ConcurrentLinkedDeque<CircuitBreakerEvent> events = new ConcurrentLinkedDeque<>();

    @PostConstruct
    void subscribeEvents() {
        // 后续按需创建的 per-bot breaker（首次投递时）也要订阅事件
        registry.getEventPublisher().onEntryAdded(entry -> entry.getAddedEntry().getEventPublisher()
                .onEvent(this::recordEvent));
        registry.getAllCircuitBreakers().forEach(cb ->
                cb.getEventPublisher().onEvent(this::recordEvent));
    }

    /** 记录熔断事件（环形缓冲，超限丢弃最旧） */
    private synchronized void recordEvent(CircuitBreakerEvent event) {
        events.addLast(event);
        while (events.size() > EVENT_BUFFER_SIZE) {
            events.pollFirst();
        }
    }

    /**
     * 每 5s 发布 per-bot 熔断状态 gauge（0=闭合 1=半开 2=打开）。
     * 只有发生过投递的 bot 才有 breaker（懒创建），零流量 bot 不出指标。
     */
    @Scheduled(fixedDelay = 5000, scheduler = com.relaygate.config.SchedulingDomains.HOUSEKEEPING)
    public void publishStates() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.OBS_BREAKER);
        try {
            for (CircuitBreaker cb : registry.getAllCircuitBreakers()) {
                String name = cb.getName();
                if (!name.startsWith(AgentBreakers.PREFIX)) {
                    continue;
                }
                String botKey = name.substring(AgentBreakers.PREFIX.length());
                metrics.breakerState(botKey, stateCode(cb.getState()));
            }
        } catch (Exception e) {
            log.warn("熔断状态指标发布异常（下轮重试）: {}", e.getMessage());
        }
    }

    /** /actuator/circuitbreakers 快照：全部 breaker 状态与关键参数/计数 */
    public List<Map<String, Object>> breakerSnapshots() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (CircuitBreaker cb : registry.getAllCircuitBreakers().stream()
                .sorted(Comparator.comparing(CircuitBreaker::getName)).toList()) {
            CircuitBreaker.Metrics m = cb.getMetrics();
            Map<String, Object> snapshot = new LinkedHashMap<>();
            snapshot.put("name", cb.getName());
            snapshot.put("botKey", cb.getName().startsWith(AgentBreakers.PREFIX)
                    ? cb.getName().substring(AgentBreakers.PREFIX.length()) : cb.getName());
            snapshot.put("state", cb.getState().name());
            snapshot.put("failureRate", m.getFailureRate());
            snapshot.put("slowCallRate", m.getSlowCallRate());
            snapshot.put("numberOfSuccessfulCalls", m.getNumberOfSuccessfulCalls());
            snapshot.put("numberOfFailedCalls", m.getNumberOfFailedCalls());
            snapshot.put("numberOfNotPermittedCalls", m.getNumberOfNotPermittedCalls());
            list.add(snapshot);
        }
        return list;
    }

    /** /actuator/circuitbreakerevents：近端事件（新→旧），可按 breaker 名过滤 */
    public List<Map<String, Object>> recentEvents(String breakerName, int limit) {
        int cap = Math.min(Math.max(limit, 1), EVENT_BUFFER_SIZE);
        return events.stream()
                .filter(e -> breakerName == null || breakerName.isBlank()
                        || e.getCircuitBreakerName().equals(breakerName))
                .sorted(Comparator.comparing(CircuitBreakerEvent::getCreationTime).reversed())
                .limit(cap)
                .map(e -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("circuitBreakerName", e.getCircuitBreakerName());
                    row.put("eventType", e.getEventType().name());
                    row.put("creationTime", e.getCreationTime().toString());
                    // 状态迁移事件附带迁移方向（诊断「打开后是否发生过半开试验」的核心字段）
                    if (e instanceof io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent t) {
                        row.put("stateTransition", t.getStateTransition().name());
                    }
                    return row;
                })
                .collect(Collectors.toList());
    }

    /** 状态 → 指标码（0=闭合 1=半开 2=打开；FORCED_OPEN 等编程态不会出现，并入打开） */
    static int stateCode(CircuitBreaker.State state) {
        return switch (state) {
            case CLOSED -> 0;
            case HALF_OPEN -> 1;
            default -> 2;
        };
    }
}
