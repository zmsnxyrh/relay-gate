package com.relaygate.longconn;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.config.RelayProperties;
import com.relaygate.common.InstanceIdentity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 长连接编排器：配置同步（30s 刷新周期对齐）+ per-bot 选主 tick + 连接生命周期。
 *
 * <p>desired = enabled ∧ SMART ∧ connection_mode=longconn ∧ 凭证齐全；配置热切换
 * （webhook↔longconn）随本循环 5s 生效：新 longconn → 建选主抢主；退出 longconn → 优雅让主断连。
 * <b>优雅让主</b>（SmartLifecycle.stop）：先 release lease + 断连再放行 in-flight 消化。
 * 不同 longconn bot 的连接可分布在不同 Pod（per-bot 独立选主天然打散）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LongConnManager implements SmartLifecycle {

    /** 选主切换指标名 */
    static final String METRIC_LEADER_SWITCH = "relay_longconn_leader_switch_total";

    /** 重连指标名 */
    static final String METRIC_RECONNECT = "relay_longconn_reconnect_total";

    private final BotConfigRegistry botConfigRegistry;
    private final RelayProperties relayProperties;
    private final WsTransport.Factory transportFactory;
    private final WsBotConnection.Timing timing;
    private final WsConnectionRegistry connectionRegistry;
    private final StringRedisTemplate redisTemplate;
    private final InstanceIdentity instanceIdentity;
    private final LongConnIngestAdapter ingestAdapter;
    private final RelayMetrics metrics;
    private final AuditLogger auditLogger;
    private final StreamPusher streamPusher;

    /** per-bot 上下文 */
    private final ConcurrentHashMap<String, BotContext> contexts = new ConcurrentHashMap<>();

    private volatile boolean running = false;

    /** 单 bot 的选主 + 连接组合 */
    private final class BotContext {

        /** 创建时的 bot 配置快照（凭证变更=重建上下文） */
        final BotRuntimeConfig bot;

        final WsLeaderElector elector;

        final WsBotConnection connection;

        BotContext(BotRuntimeConfig bot) {
            this.bot = bot;
            this.elector = new WsLeaderElector(bot.botKey(), instanceIdentity.id(), redisTemplate,
                    Duration.ofSeconds(relayProperties.getLongconn().getLeaseTtlSeconds()),
                    electorCallback(bot.botKey()));
            RelayProperties.Longconn p = relayProperties.getLongconn();
            this.connection = new WsBotConnection(bot.botKey(), bot.wsBotId(), bot.wsSecret(), p.getWsUrl(),
                    transportFactory, timing, connectionCallback(bot.botKey()),
                    Duration.ofSeconds(p.getHeartbeatIntervalSeconds()).toMillis(),
                    Duration.ofSeconds(p.getHeartbeatDeadAfterSeconds()).toMillis(),
                    Duration.ofSeconds(p.getReconnectBaseDelaySeconds()).toMillis(),
                    Duration.ofSeconds(p.getReconnectMaxDelaySeconds()).toMillis(),
                    Duration.ofSeconds(p.getRequestTimeoutSeconds()).toMillis());
        }

        void teardown(String reason) {
            elector.gracefulRelease();
            connection.shutdown();
            connectionRegistry.unregister(bot.botKey());
            streamPusher.clearActive(bot.botKey());   // 配置下线同口径清清单
            log.info("长连接上下文下线 botKey={} reason={}", bot.botKey(), reason);
        }
    }

    /** 选主回调：抢主建连+接管认领 / 失主断连清清单 / 冻结告警 */
    private WsLeaderElector.Callback electorCallback(String botKey) {
        return new WsLeaderElector.Callback() {
            @Override
            public void onAcquired() {
                leaderSwitched(botKey, "acquired");
                contexts.computeIfPresent(botKey, (k, ctx) -> {
                    ctx.connection.start();
                    return ctx;
                });
                // 接管续推认领：独立线程执行——扫描+批量读不阻塞选主 tick；
                // 注册只进内存清单，实际推送由 tick 驱动、自然等订阅就绪（registry 仅 onSubscribed 注册）
                Thread.ofVirtual().name("ws-adopt-" + botKey).start(() -> {
                    try {
                        streamPusher.adoptOrphanSessions(botKey);
                    } catch (Exception e) {
                        log.warn("接管认领异常 botKey={}（下次切换重扫）: {}", botKey, e.getMessage());
                    }
                });
            }

            @Override
            public void onLost(String reason, String result) {
                leaderSwitched(botKey, result);
                contexts.computeIfPresent(botKey, (k, ctx) -> {
                    ctx.connection.shutdown();
                    return ctx;
                });
                connectionRegistry.unregister(botKey);
                // 清空本 bot 推送清单：扫描认领为唯一恢复来源——防存量清单
                // 旁路「仅认领未证实收口」过滤（对已被新主收口的会话补发终帧必被拒），同实例
                // 重抢主从零重建、E2E 才能实际测到扫描路径
                streamPusher.clearActive(botKey);
            }

            @Override
            public void onFrozen() {
                leaderSwitched(botKey, "frozen");
            }
        };
    }

    /** 连接回调：注册/注销 + 帧分发（bot 配置逐帧取最新，热刷新生效） */
    private WsBotConnection.Callback connectionCallback(String botKey) {
        return new WsBotConnection.Callback() {
            @Override
            public void onSubscribed() {
                contexts.computeIfPresent(botKey, (k, ctx) -> {
                    connectionRegistry.register(botKey, ctx.connection);
                    return ctx;
                });
                metrics.longconnConnected(botKey, true);
            }

            @Override
            public void onMessage(WsFrame frame) {
                botConfigRegistry.getBot(botKey).ifPresentOrElse(
                        bot -> ingestAdapter.handleMessage(bot, frame),
                        () -> log.warn("长连接消息到达但 bot 已下线 botKey={}", botKey));
            }

            @Override
            public void onEvent(WsFrame frame) {
                botConfigRegistry.getBot(botKey).ifPresentOrElse(
                        bot -> ingestAdapter.handleEvent(bot, frame),
                        () -> log.warn("长连接事件到达但 bot 已下线 botKey={}", botKey));
            }

            @Override
            public void onKicked() {
                metrics.count(METRIC_RECONNECT, "botKey", botKey, "reason", "kicked");
                contexts.computeIfPresent(botKey, (k, ctx) -> {
                    ctx.elector.forceYield();
                    return ctx;
                });
            }

            @Override
            public void onDisconnected(String reason) {
                metrics.count(METRIC_RECONNECT, "botKey", botKey, "reason", "lost");
                connectionRegistry.unregister(botKey);
                metrics.longconnConnected(botKey, false);
            }
        };
    }

    /** 主循环：配置同步 + 选主 tick（每 5s） */
    @Scheduled(fixedDelayString = "${relay.longconn.elector-poll-ms:5000}",
            scheduler = com.relaygate.config.SchedulingDomains.LONGCONN)
    public void tick() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.LONGCONN_ELECTOR);
        if (!running) {
            return;
        }
        try {
            syncContexts();
        } catch (Exception e) {
            log.warn("长连接配置同步异常（下轮重试）: {}", e.getMessage());
        }
        for (BotContext ctx : contexts.values()) {
            try {
                // 连接健康让主：到 Redis 正常（LEADER，非 FROZEN）+ 企微持续不通 → 主动让主。
                // 退避上限 30s < 阈值 60s，判定前已充分尝试重连；全网中断时切换无害空转
                long unhealthyThresholdMillis = relayProperties.getLongconn().getUnhealthyYieldSeconds() * 1000L;
                if (unhealthyThresholdMillis > 0 && ctx.elector.role() == WsLeaderElector.Role.LEADER
                        && ctx.connection.unhealthyForMillis() > unhealthyThresholdMillis) {
                    log.warn("持主者长连接失联超 {}s，主动让主（连接健康联动，备 Pod 接管试连）botKey={}",
                            relayProperties.getLongconn().getUnhealthyYieldSeconds(), ctx.bot.botKey());
                    ctx.elector.unhealthyYield();
                    continue;
                }
                ctx.elector.tick();
            } catch (Exception e) {
                log.warn("选主 tick 异常 botKey={}: {}", ctx.bot.botKey(), e.getMessage());
            }
        }
    }

    /** desired/actual 差分：新建/下线/凭证变更重建 */
    private void syncContexts() {
        Map<String, BotRuntimeConfig> desired = new HashMap<>();
        for (BotRuntimeConfig bot : botConfigRegistry.enabledBots()) {
            if (bot.type() != BotType.SMART || bot.connectionMode() != ConnectionMode.LONGCONN) {
                // v2.9  加固：非法组合显式 warn（现状静默跳过排障不可见；admin 入口已拒，DB 直改可能绕过）
                if (bot.type() == BotType.APP && bot.connectionMode() == ConnectionMode.LONGCONN) {
                    log.warn("非法组合「自建应用 × 长连接」跳过连接 botKey={}（仅智能机器人支持 longconn，决策 #14）",
                            bot.botKey());
                }
                continue;
            }
            if (isBlank(bot.wsBotId()) || isBlank(bot.wsSecret())) {
                log.warn("longconn bot 凭证不全，跳过连接 botKey={}（ws_bot_id/ws_secret 缺失）", bot.botKey());
                continue;
            }
            desired.put(bot.botKey(), bot);
        }
        // 下线：不再是 longconn / 被禁用 / 凭证变更（重建）
        for (Map.Entry<String, BotContext> e : contexts.entrySet()) {
            BotRuntimeConfig want = desired.get(e.getKey());
            BotContext ctx = e.getValue();
            boolean credentialChanged = want != null
                    && (!want.wsBotId().equals(ctx.bot.wsBotId()) || !want.wsSecret().equals(ctx.bot.wsSecret()));
            if (want == null || credentialChanged) {
                contexts.remove(e.getKey(), ctx);
                ctx.teardown(want == null ? "配置退出 longconn/禁用" : "凭证变更重建");
            }
        }
        // 新建
        for (Map.Entry<String, BotRuntimeConfig> e : desired.entrySet()) {
            contexts.computeIfAbsent(e.getKey(), k -> {
                log.info("长连接上下文上线 botKey={}", k);
                return new BotContext(e.getValue());
            });
        }
    }

    /** 选主切换统一审计+指标 */
    private void leaderSwitched(String botKey, String result) {
        metrics.count(METRIC_LEADER_SWITCH, "botKey", botKey, "result", result);
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.WS_LEADER.getCode())
                .result(result)
                .botKey(botKey)
                .build());
    }

    // ------------------------------------------------------------------
    // SmartLifecycle：启动/优雅让主
    // ------------------------------------------------------------------

    @Override
    public void start() {
        running = true;
        log.info("长连接管理器启动 instanceId={}", instanceIdentity.id());
    }

    @Override
    public void stop() {
        running = false;
        for (Map.Entry<String, BotContext> e : contexts.entrySet()) {
            try {
                e.getValue().teardown("优雅停机让主");
            } catch (Exception ex) {
                log.warn("优雅让主异常 botKey={}: {}", e.getKey(), ex.getMessage());
            }
        }
        contexts.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
