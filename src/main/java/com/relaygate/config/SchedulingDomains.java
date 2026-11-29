package com.relaygate.config;

/**
 * 调度域隔离（回归 BUG-B，2026-11-20）：@Scheduled 原先共享 Boot 自动配置的单一调度器，
 * 启动后首个调度任务疑似阻塞（容器重建后网络/首连病理，2~5min 自愈、间歇 4/5）时
 * **全体定时任务停摆**——消费循环/WAL 探测/低水位恢复/bot 刷新/熔断与积压 gauge 全冻结。
 *
 * <p>按下游依赖拆 4 个独立 {@link org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler}
 * （{@code @Scheduled(scheduler = …)} 逐任务指定，Spring 6.2 支持），任一域阻塞不殃及其余；
 * 平台线程池（非虚拟线程）——jstack/jcmd 经典转储可见，契合 BUG-B 的可诊断性教训
 * （虚拟线程未挂载时经典转储不可见）。各域另设 ErrorHandler：未捕获 Throwable 记 ERROR
 * 不外抛（fixed-delay 任务异常逃逸会静默终止后续触发链，SilentCancellationException 除外）。</p>
 *
 * <p>域划分（同下游同域，下游故障只冻结自己的域）：</p>
 * <ul>
 *   <li>{@link #QUEUE}（pool 2，Redis）：消费 reconcile/XCLAIM 回收/死信搬运/WAL 探测+低水位恢复</li>
 *   <li>{@link #LONGCONN}（pool 2，WS+Redis）：选主轮询/流式推送 tick/空闲会话扫描</li>
 *   <li>{@link #ARCHIVE}（pool 1，ES+文件）：归档搬运</li>
 *   <li>{@link #HOUSEKEEPING}（pool 2，PG+内存）：bot 配置刷新/熔断 gauge 发布</li>
 * </ul>
 */
public final class SchedulingDomains {

    /** 消费/队列/WAL 域调度器 bean 名 */
    public static final String QUEUE = "queueScheduler";

    /** 长连接/流式域调度器 bean 名 */
    public static final String LONGCONN = "longconnScheduler";

    /** 归档搬运域调度器 bean 名 */
    public static final String ARCHIVE = "archiveScheduler";

    /** 配置/观测域调度器 bean 名 */
    public static final String HOUSEKEEPING = "housekeepingScheduler";

    private SchedulingDomains() {
    }
}
