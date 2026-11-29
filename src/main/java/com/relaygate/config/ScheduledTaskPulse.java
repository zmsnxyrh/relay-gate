package com.relaygate.config;

import com.relaygate.common.metrics.RelayMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 调度任务启动自检（回归 BUG-B，2026-11-20）：启动后 @Scheduled 全体静默 2~5min（间歇）
 * 只能靠指标消失间接发现——本组件把「静默停摆」变显式 WARN。
 *
 * <p>各 @Scheduled 方法入口调用 {@link #mark(String)} 记首跳；就绪后在<b>独立守护平台线程</b>
 * （不依赖任何调度器——调度器全体冻结时自检照样跑，这是它能否报警的关键）于 +45s/+120s/+240s
 * 三个检查点核对期望任务集（BUG-B 故障窗 2~5min），缺失即 WARN + 计数
 * {@code relay_sched_late_first_fire_total{task}}（Grafana/Loki 可告警）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ScheduledTaskPulse {

    /** 消费 reconcile（5s） */
    public static final String QUEUE_RECONCILE = "queue.reconcile";
    /** XCLAIM 回收（10s） */
    public static final String QUEUE_XCLAIM = "queue.xclaim";
    /** 死信搬运（10s） */
    public static final String QUEUE_DEADLETTER = "queue.deadletter";
    /** WAL 探测+重放（30s） */
    public static final String WAL_PROBE = "wal.probe";
    /** 低水位恢复（5s） */
    public static final String WAL_LOWWATER = "wal.lowwater";
    /** 长连接选主轮询（5s） */
    public static final String LONGCONN_ELECTOR = "longconn.elector";
    /** 流式推送 tick（500ms） */
    public static final String LONGCONN_PUSHTICK = "longconn.pushtick";
    /** 空闲会话扫描（30s） */
    public static final String STREAM_IDLESCAN = "stream.idlescan";
    /** 归档搬运（5s，可配） */
    public static final String ARCHIVE_SHIP = "archive.ship";
    /** bot 配置刷新（30s） */
    public static final String CONFIG_REFRESH = "config.refresh";
    /** 熔断 gauge 发布（5s） */
    public static final String OBS_BREAKER = "obs.breaker";

    /** 期望任务全集（与各 @Scheduled 入口的 mark() 一一对应，新增调度任务须同步登记） */
    private static final List<String> EXPECTED = List.of(
            QUEUE_RECONCILE, QUEUE_XCLAIM, QUEUE_DEADLETTER, WAL_PROBE, WAL_LOWWATER,
            LONGCONN_ELECTOR, LONGCONN_PUSHTICK, STREAM_IDLESCAN, ARCHIVE_SHIP,
            CONFIG_REFRESH, OBS_BREAKER);

    /** 检查点（秒，自就绪起算）：45s 覆盖全部 30s 周期任务首跳；120/240s 卡 BUG-B 故障窗（2~5min） */
    private static final long[] CHECKPOINTS_SECONDS = {45, 120, 240};

    /** 任务 → 首跳时刻（epoch millis）。静态注册表：mark() 调用点零注入（8 个类构造器不动） */
    private static final Map<String, Long> FIRST_FIRE = new ConcurrentHashMap<>();

    /** 指标出口 */
    private final RelayMetrics metrics;

    /** @Scheduled 方法入口登记首跳（幂等；放在方法第一行——在 early-return 守卫之前，量的是调度脉搏） */
    public static void mark(String task) {
        FIRST_FIRE.computeIfAbsent(task, k -> System.currentTimeMillis());
    }

    @EventListener(ApplicationReadyEvent.class)
    public void startSelfCheck() {
        long readyAt = System.currentTimeMillis();
        Thread.ofPlatform().daemon().name("sched-pulse-check").start(() -> {
            for (int i = 0; i < CHECKPOINTS_SECONDS.length; i++) {
                long checkpoint = CHECKPOINTS_SECONDS[i];
                sleepUntil(readyAt + checkpoint * 1000);
                List<String> missing = EXPECTED.stream()
                        .filter(t -> !FIRST_FIRE.containsKey(t)).toList();
                long elapsed = (System.currentTimeMillis() - readyAt) / 1000;
                if (missing.isEmpty()) {
                    if (i == 0) {
                        log.info("调度任务启动自检通过：{} 个任务在 {}s 内全部首跳", EXPECTED.size(), elapsed);
                    }
                    return;   // 全员到齐即收工（后续再停摆属运行期事件，由各任务自身日志/指标呈现）
                }
                for (String task : missing) {
                    metrics.count("relay_sched_late_first_fire_total", "task", task);
                }
                log.warn("调度任务启动自检（+{}s）：{} 无首跳——疑似调度停摆（回归 BUG-B 病理："
                                + "检查 sched-* 线程栈/下游首连，jcmd Thread.dump_to_file -format=json 定谳）",
                        elapsed, missing);
            }
        });
    }

    private static void sleepUntil(long deadlineMillis) {
        long remain;
        while ((remain = deadlineMillis - System.currentTimeMillis()) > 0) {
            try {
                Thread.sleep(remain);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
