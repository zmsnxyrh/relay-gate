package com.relaygate.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 业务指标统一出口。
 * 集中管理避免各域散建 Meter 造成命名漂移。
 */
@Component
public class RelayMetrics {

    /** 指标注册中心 */
    private final MeterRegistry registry;

    /** 缓存的计数器（key = name|tags） */
    private final ConcurrentHashMap<String, Counter> counters = new ConcurrentHashMap<>();

    /** 降级状态 gauge（1=degraded） */
    private final AtomicLong degradedFlag = new AtomicLong(0);

    /** WAL 行数 gauge（未重放积压） */
    private final AtomicLong walPendingLines = new AtomicLong(0);

    /** per-bot 主队列积压 gauge（低水位探测循环顺带发布，告警 relay_stream_backlog 用） */
    private final ConcurrentHashMap<String, AtomicLong> backlogGauges = new ConcurrentHashMap<>();

    /** per-bot 长连接就绪 gauge（1=本 Pod 持有已订阅连接，v2.5） */
    private final ConcurrentHashMap<String, AtomicLong> longconnConnectedGauges = new ConcurrentHashMap<>();

    /** per-bot agent 熔断状态 gauge（0=闭合 1=半开 2=打开，v2.11 步骤 19） */
    private final ConcurrentHashMap<String, AtomicLong> breakerStateGauges = new ConcurrentHashMap<>();

    /** per-bot 投递在途 gauge（含分片排队；主循环+XCLAIM 合计，容量修复①补观测） */
    private final ConcurrentHashMap<String, AtomicLong> deliverInflightGauges = new ConcurrentHashMap<>();

    public RelayMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("relay_degraded", degradedFlag, AtomicLong::get)
                .description("Redis 降级状态（1=降级中）").register(registry);
        Gauge.builder("relay_wal_pending_lines", walPendingLines, AtomicLong::get)
                .description("WAL 未重放行数").register(registry);
    }

    /**
     * 更新 per-bot 主队列积压 gauge（XLEN；负值忽略——Redis 不可判时不发布）。
     *
     * @param botKey 机器人标识
     * @param length 主队列当前长度
     */
    public void backlog(String botKey, long length) {
        if (length < 0) {
            return;
        }
        backlogGauges.computeIfAbsent(botKey, k -> {
            AtomicLong gauge = new AtomicLong();
            Gauge.builder("relay_stream_backlog", gauge, AtomicLong::get)
                    .tag("botKey", k)
                    .description("主队列积压条数（XLEN，XACK+XDEL 后即真实积压）")
                    .register(registry);
            return gauge;
        }).set(length);
    }

    /**
     * 计数（自动建带 tag 计数器并缓存）。
     *
     * @param name 指标名（relay_ 前缀约定）
     * @param tags k=v 形式的 tag 对
     */
    public void count(String name, String... tags) {
        counters.computeIfAbsent(cacheKey(name, tags),
                k -> Counter.builder(name).tags(tagList(tags)).register(registry))
                .increment();
    }

    /**
     * 更新 per-bot 长连接就绪 gauge（1=本 Pod 持有已订阅连接，0=否；v2.5）。
     *
     * @param botKey 机器人标识
     * @param connected 是否就绪
     */
    public void longconnConnected(String botKey, boolean connected) {
        longconnConnectedGauges.computeIfAbsent(botKey, k -> {
            AtomicLong gauge = new AtomicLong();
            Gauge.builder("relay_longconn_connected", gauge, AtomicLong::get)
                    .tag("botKey", k)
                    .description("本 Pod 长连接订阅就绪状态（1=就绪）")
                    .register(registry);
            return gauge;
        }).set(connected ? 1 : 0);
    }

    /**
     * 更新 per-bot agent 熔断状态 gauge（v2.11 步骤 19 观测缺口：演练 15h+ 不自愈无指标可见）。
     *
     * @param botKey 机器人标识
     * @param state  状态码（0=闭合 1=半开 2=打开）
     */
    public void breakerState(String botKey, int state) {
        breakerStateGauges.computeIfAbsent(botKey, k -> {
            AtomicLong gauge = new AtomicLong();
            Gauge.builder("relay_agent_breaker_state", gauge, AtomicLong::get)
                    .tag("botKey", k)
                    .description("agent 熔断状态（0=闭合 1=半开 2=打开）")
                    .register(registry);
            return gauge;
        }).set(state);
    }

    /**
     * 更新 per-bot 投递在途 gauge（容量修复①：分片并行后消费速率对账用；
     * 计数涵盖分片 FIFO 排队中条目，主循环与 XCLAIM 接管合计）。
     *
     * @param botKey 机器人标识
     * @param value  在途条数（含排队）
     */
    public void deliverInflight(String botKey, long value) {
        deliverInflightGauges.computeIfAbsent(botKey, k -> {
            AtomicLong gauge = new AtomicLong();
            Gauge.builder("relay_deliver_inflight", gauge, AtomicLong::get)
                    .tag("botKey", k)
                    .description("投递在途条数（含分片排队，主循环+XCLAIM 合计）")
                    .register(registry);
            return gauge;
        }).set(value);
    }

    /**
     * 注册长连接活跃推送会话数 gauge。
     *
     * @param supplier 会话数供给（StreamPusher::activeCount）
     */
    public void longconnActiveSessions(java.util.function.Supplier<Number> supplier) {
        Gauge.builder("relay_longconn_active_sessions", supplier)
                .description("本 Pod 长连接活跃推送会话数（接管认领清单大小）")
                .strongReference(true)
                .register(registry);
    }

    /**
     * 注册通用 gauge（v2.7 归档滞留/es_up 等；name 须带 relay_ 前缀全称）。
     *
     * @param name     指标全名（如 relay_archive_shipment_lag_files）
     * @param supplier 数值供给（strongReference 防 lambda 被弱引用回收）
     */
    public void gauge(String name, java.util.function.Supplier<Number> supplier) {
        Gauge.builder(name, supplier).strongReference(true).register(registry);
    }

    /** 降级状态置位 */
    public void markDegraded(boolean degraded) {
        degradedFlag.set(degraded ? 1 : 0);
    }

    /** WAL 积压行数更新 */
    public void walPending(long lines) {
        walPendingLines.set(lines);
    }

    private static String cacheKey(String name, String... tags) {
        StringBuilder sb = new StringBuilder(name);
        for (int i = 0; i + 1 < tags.length; i += 2) {
            sb.append('|').append(tags[i]).append('=').append(tags[i + 1]);
        }
        return sb.toString();
    }

    private static java.util.List<Tag> tagList(String... tags) {
        java.util.List<Tag> list = new java.util.ArrayList<>(tags.length / 2);
        for (int i = 0; i + 1 < tags.length; i += 2) {
            list.add(Tag.of(tags[i], tags[i + 1]));
        }
        return list;
    }
}
