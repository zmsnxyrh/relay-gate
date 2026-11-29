package com.relaygate.wal;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * 降级状态机。
 * Redis 异常（连接错误/超时/OOM）与不可用同等对待；恢复由探测线程（WalReplayer）确认，
 * 消息不丢红线下的降级是合法运行状态——探针不因此摘流量。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DegradedState {

    /** 运行模式 */
    public enum Mode {

        /** 正常（Redis 直写） */
        NORMAL,

        /** 降级（写 WAL，本地桶限流） */
        REDIS_DOWN
    }

    /** 审计出口 */
    private final AuditLogger auditLogger;

    /** 指标出口 */
    private final RelayMetrics metrics;

    /** 当前模式 */
    private volatile Mode mode = Mode.NORMAL;

    /** 进入降级的时刻（epoch 毫秒；正常态为 0） */
    private volatile long degradedSinceMillis = 0;

    /** 降级开始监听器 */
    private final java.util.List<java.util.function.Consumer<String>> degradeListeners =
            new java.util.concurrent.CopyOnWriteArrayList<>();

    /** 是否 Redis 健康（正常路径可直写） */
    public boolean isRedisHealthy() {
        return mode == Mode.NORMAL;
    }

    /** 注册降级开始监听器（markRedisDown 状态切换后回调，参数=触发原因） */
    public void addDegradeListener(java.util.function.Consumer<String> listener) {
        degradeListeners.add(listener);
    }

    /** 当前模式 */
    public Mode currentMode() {
        return mode;
    }

    /** 降级持续时长（秒；正常态 0） */
    public long degradedSeconds() {
        return mode == Mode.REDIS_DOWN ? (System.currentTimeMillis() - degradedSinceMillis) / 1000 : 0;
    }

    /**
     * 标记 Redis 不可用（幂等；首次切换写审计+指标）。
     *
     * @param cause 触发原因
     */
    public void markRedisDown(String cause) {
        if (mode == Mode.REDIS_DOWN) {
            return;
        }
        mode = Mode.REDIS_DOWN;
        degradedSinceMillis = System.currentTimeMillis();
        metrics.markDegraded(true);
        log.warn("进入降级模式（写 WAL 兜底）cause={}", cause);
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.DEGRADE.getCode())
                .result("redis_down")
                .context(java.util.Map.of("cause", String.valueOf(cause)))
                .build());
        for (java.util.function.Consumer<String> listener : degradeListeners) {
            try {
                listener.accept(String.valueOf(cause));
            } catch (Exception e) {
                log.warn("降级监听器异常（忽略）: {}", e.getMessage());
            }
        }
    }

    /**
     * 标记恢复（幂等；由探测+试写成功后调用）。
     */
    public void markRedisUp() {
        if (mode == Mode.NORMAL) {
            return;
        }
        long lasted = degradedSeconds();
        mode = Mode.NORMAL;
        degradedSinceMillis = 0;
        metrics.markDegraded(false);
        log.info("降级恢复（持续 {}s），开始 WAL 重放", lasted);
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.DEGRADE.getCode())
                .result("redis_up")
                .context(java.util.Map.of("lastedSeconds", String.valueOf(lasted)))
                .build());
    }
}
