package com.relaygate.longconn;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptKey;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.RelayProperties;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * 长连接流式推送器：
 * 持主 Pod 的「虚拟拉取方」——append 写 Redis 会话状态，本推送器按可配间隔取全量内容
 * 以 aibot_respond_msg(stream.id=messageId, req_id=透传) 主动推送。
 *
 * <p><b>节流合并（配额保护）</b>：默认 3s/帧（会话配额 30/min 保守口径），节流期间新增在会话
 * 状态里累积、下轮一拍送出（只降帧率不损内容）；<b>finish 单帧直发不节流</b>（全量+finish=true
 * 定稿，v2.6）。**content 为全量替换**——平台 2026-11-26 夜三实验二次定谳（E5/E5b/E5c）：每拍 content 替换气泡全文、空串 finish 清空气泡（11-25「增量追加」定谳作废，疑似平台
 * 两日间变更行为）：**对内 append 语义不变**（下游仍按增量片段追加，Redis 会话缓冲本就累积全量），
 * 推送侧每拍直送缓冲全量（方案 X）；sentLen 语义转为「已推全量长度」（判断有无
 * 新内容，ack 成功才 advance）；**finish/idle/force 收尾一律送当前缓冲全量、严禁空串**（空=清空
 * 用户已见内容，E5c 实锤）；**全量超官方 20480B 截前 20KB 推送**（替换语义下截断尾部+WARN，
 * 归档仍取完整缓冲）；<b>10min 会话总时长强制收尾按会话出生时刻 createdAt 计时</b>（平台硬限；
 * 认领重建不重置窗口，v2.9 终审）。推送失败不 advance——下轮重推全量（替换语义下幂等），内容不丢。</p>
 *
 * <p><b>接管续推</b>：推送会话清单是持主 Pod 的内存态，主备切换后新主无清单
 * → 在途气泡悬挂至平台 10min 硬限（发布 SOP 每次滚动发布都走该路径，非小概率）。新主
 * onAcquired 扫描 relay:ss:* 认领「未证实收口」会话重建清单（扫描为唯一恢复来源——
 * onLost/teardown 按 botKey 清空本清单，同实例重抢主同样从零重建）；复用全量推送语义从
 * Redis sentLen 续推，断口内容下帧补齐（间隙=切换窗口，用户可感知短暂冻结、内容不丢）。</p>
 *
 * <p><b>护栏①（v2.9）</b>：终帧（finish/force_finish/cap_finish/过期收口）连续失败
 * 3 次 → 出清单 + orphan 墓碑 + 审计 orphan_dropped——防气泡已被平台掐断后 500ms 级永续
 * 重试；计数器成功清零、仅终帧生效（refresh 帧失败保持无限重推自愈）。</p>
 *
 * <p><b>降级收口</b>：markRedisDown 时对内存活跃清单中所有会话 best-effort 补推
 * 「繁忙」终帧后清空（防气泡悬挂至平台 10min 硬限；推送会话由推送侧内存跟踪、不依赖 Redis）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StreamPusher {

    /** 推帧/节流指标名 */
    static final String METRIC_PUSH_FRAMES = "relay_longconn_push_frames_total";
    static final String METRIC_THROTTLE_MERGE = "relay_longconn_throttle_merge_total";

    /** 终帧连败出清单上限 */
    static final int FINAL_FAIL_LIMIT = 3;

    /** 活跃推送会话 */
    static final class ActiveSession {

        final String botKey;

        final String reqId;

        final long registeredAt;

        /** 会话出生时刻（Redis createdAt；0=v2.9 前存量会话，10min 硬限计时基准） */
        final long bornAt;

        /** 上次刷新帧 ack 成功时刻（0=尚未推送过） */
        volatile long lastPushAt;

        /** 同 req_id 单飞（串行等回执，对齐官方 SDK 语义） */
        volatile boolean inFlight;

        /** 终帧连续失败计数（护栏①：仅终帧累加、任何成功清零） */
        volatile int finalFailCount;

        ActiveSession(String botKey, String reqId, long registeredAt) {
            this(botKey, reqId, registeredAt, 0L);
        }

        ActiveSession(String botKey, String reqId, long registeredAt, long bornAt) {
            this.botKey = botKey;
            this.reqId = reqId;
            this.registeredAt = registeredAt;
            this.bornAt = bornAt;
        }

        /** 10min 硬限计时基准：出生时刻优先，存量会话（bornAt=0）退化注册时刻 */
        long hardLimitBase() {
            return bornAt > 0 ? bornAt : registeredAt;
        }
    }

    private final StreamSessionManager streamSessionManager;
    private final WsConnectionRegistry connectionRegistry;
    private final BotConfigRegistry botConfigRegistry;
    private final RelayProperties relayProperties;
    private final PromptTemplates promptTemplates;
    private final DegradedState degradedState;
    private final AuditLogger auditLogger;
    private final RelayMetrics metrics;
    private final com.relaygate.queue.MessageIdIndex messageIdIndex;
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;
    /** 逐帧出站审计 */
    private final StreamFrameAudit streamFrameAudit;

    /** messageId → 活跃会话 */
    private final ConcurrentHashMap<String, ActiveSession> active = new ConcurrentHashMap<>();

    /** 时钟（单测注入；生产 System#currentTimeMillis） */
    LongSupplier clock = System::currentTimeMillis;

    @PostConstruct
    void registerDegradeListener() {
        degradedState.addDegradeListener(cause -> closeActiveSessionsOnDegraded());
        // 接管清单 gauge：onLost 清空→0、认领回升；E2E ws-stream-takeover 断言用
        metrics.longconnActiveSessions(this::activeCount);
    }

    /** 注册活跃推送会话（首帧占位 ack 成功后调用） */
    public void register(String messageId, String botKey, String reqId) {
        active.put(messageId, new ActiveSession(botKey, reqId, clock.getAsLong()));
    }

    /** 注销（会话收口/下线） */
    public void unregister(String messageId) {
        active.remove(messageId);
    }

    /**
     * 让主/被踢/配置下线：按 botKey 清空推送会话清单。
     *
     * @return 清除数量（观测/日志）
     */
    public int clearActive(String botKey) {
        int before = active.size();
        active.entrySet().removeIf(e -> e.getValue().botKey.equals(botKey));
        int removed = before - active.size();
        if (removed > 0) {
            log.info("让主清空推送会话清单 botKey={} 清除 {} 个（由新主扫描认领恢复）", botKey, removed);
        }
        return removed;
    }

    /**
     * 接管认领：新主 onAcquired 触发（异步执行，勿阻塞选主 tick）——扫描
     * relay:ss:* 「未证实收口」会话（finish=0 ∨ finish=1∧无 finalAck，含 orphan 墓碑跳过）→
     * 批量读 msgid 索引 → 仅认领 botKey 归本实例新持主的会话（每 bot 恰一主、各 Pod 各自
     * 认领不重不漏；webhook 型会话按归属自然排除）→ 注册清单。注册后 tick 自然续推（全量
     * 语义从 Redis sentLen 断点起，断口内容下帧补齐；推送等订阅就绪——registry 仅
     * onSubscribed 注册）。降级期跳过。
     */
    public void adoptOrphanSessions(String adoptedBotKey) {
        if (!degradedState.isRedisHealthy()) {
            log.info("降级期跳过接管认领 botKey={}（下次切换认领）", adoptedBotKey);
            return;
        }
        List<String[]> candidates = new java.util.ArrayList<>();
        streamSessionManager.scanUnclosedSessions((messageId, createdAt) ->
                candidates.add(new String[]{messageId, String.valueOf(createdAt)}));
        if (candidates.isEmpty()) {
            return;
        }
        List<String> ids = candidates.stream().map(c -> c[0]).toList();
        Map<String, com.relaygate.queue.MessageIdIndex.AdoptInfo> index = messageIdIndex.loadBatch(ids);
        int adopted = 0;
        for (String[] candidate : candidates) {
            String messageId = candidate[0];
            long createdAt = Long.parseLong(candidate[1]);
            com.relaygate.queue.MessageIdIndex.AdoptInfo info = index.get(messageId);
            if (info == null) {
                // 无索引（TTL 过/写失败）或不可解析：无法认领，气泡由平台硬限收口——留对账线索
                log.warn("未收口会话无寻址索引（无法认领）messageId={}", messageId);
                continue;
            }
            if (!adoptedBotKey.equals(info.botKey())) {
                continue;
            }
            active.put(messageId, new ActiveSession(info.botKey(), info.reqId(),
                    clock.getAsLong(), createdAt));
            adopted++;
        }
        if (adopted > 0) {
            log.info("接管认领在途流式会话 {} 个 botKey={}（从 sentLen 断点续推）", adopted, adoptedBotKey);
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.WS_EVENT.getCode())
                    .result("takeover_adopted")
                    .botKey(adoptedBotKey)
                    .context(Map.of("sessions", String.valueOf(adopted)))
                    .build());
        }
    }

    /** 当前活跃会话数（观测/测试） */
    public int activeCount() {
        return active.size();
    }

    /** 推送取样主循环（每 500ms；降级期跳过——收口由降级监听器处理） */
    @Scheduled(fixedDelayString = "${relay.longconn.push-tick-ms:500}",
            scheduler = com.relaygate.config.SchedulingDomains.LONGCONN)
    public void tick() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.LONGCONN_PUSHTICK);
        if (!degradedState.isRedisHealthy()) {
            return;
        }
        long now = clock.getAsLong();
        for (Map.Entry<String, ActiveSession> entry : active.entrySet()) {
            try {
                driveOne(entry.getKey(), entry.getValue(), now);
            } catch (Exception e) {
                log.debug("流式推送 tick 异常 messageId={}: {}", entry.getKey(), e.getMessage());
            }
        }
    }

    private void driveOne(String messageId, ActiveSession session, long now) {
        if (session.inFlight) {
            return;   // 同 req_id 单飞：上一帧等回执中
        }
        long maxDurationMillis = millis(relayProperties.getLongconn().getSessionMaxDurationSeconds());
        var connectionOpt = connectionRegistry.get(session.botKey);
        if (connectionOpt.isEmpty()) {
            // 让主/断连窗口本 Pod 无连接：超平台 10min 窗口的会话直接出清单（气泡由平台硬限收口）
            if (now - session.registeredAt > maxDurationMillis) {
                active.remove(messageId);
            }
            return;
        }
        WsBotConnection connection = connectionOpt.get();

        StreamSessionManager.PeekResult peek = streamSessionManager.peek(messageId);
        if (!peek.exists()) {
            // 会话过期/TTL：**不推空终帧**（替换语义下空串=清空用户已见气泡，E5c 实锤）——
            // 气泡由平台 10min 硬限处理，出清单留痕
            active.remove(messageId);
            log.warn("会话已过期/TTL，放弃收尾（不推空帧防清空气泡；气泡由平台硬限处理）"
                    + "messageId={} botKey={}", messageId, session.botKey);
            return;
        }
        byte[] all = peek.content().getBytes(StandardCharsets.UTF_8);
        // sentLen=已推全量长度（推送位点）：仅用于判断有无新内容与审计位点，不再切增量
        boolean hasNew = all.length > peek.sentLen();
        boolean oversized = all.length > maxContentBytes();
        boolean hardLimit = now - session.hardLimitBase() >= maxDurationMillis;
        if (peek.finish() || hardLimit || (hasNew && oversized)) {
            if (all.length == 0) {
                // 空缓冲收尾（idle_finish 空会话/拦截孤儿）：**不推帧**——空串 finish=清空用户气泡
                //（E5c 实锤，spec b 严禁空串）；出清单+置收口证实（防接管重认领），气泡由平台硬限处理
                active.remove(messageId);
                streamSessionManager.markFinalAck(messageId, "1");
                log.info("空缓冲收尾：不推空终帧（防清空气泡）出清单 messageId={} botKey={}",
                        messageId, session.botKey);
                return;
            }
            if (hardLimit) {
                // 10min 硬限：按会话出生时刻计时（认领重建不重置窗口，v2.9 终审）——当前缓冲全量
                //（超单帧上限截前 20KB）强制收尾，防平台掐断后 agent 仍在 append
                String push = cappedHead(peek.content());
                sendFinalize(connection, session, messageId, push, peek.content(),
                        StreamFrameAudit.TYPE_FORCE_FINISH, peek.sentLen(),
                        all.length - utf8Length(push));
                return;
            }
            // finish 拍送**当前缓冲全量**定稿（替换语义无「已全推→空终帧」概念，空串清空气泡）；
            // 刷新拍全量超官方 20480B：每拍替换全文无法分帧 → 截前 20KB 强制收尾（尾部丢弃+WARN，
            // 归档仍取完整缓冲——已知限制）；均直发不节流（v2.6 flush 语义）
            String push = cappedHead(peek.content());
            sendFinalize(connection, session, messageId, push, peek.content(),
                    oversized && !peek.finish() ? StreamFrameAudit.TYPE_CAP_FINISH
                            : StreamFrameAudit.TYPE_FINISH,
                    peek.sentLen(), all.length - utf8Length(push));
            return;
        }
        if (!hasNew) {
            return;   // 无新内容不推（替换语义下重发同文=浪费配额）
        }
        if (now - session.lastPushAt >= throttleMillis()) {
            sendRefresh(connection, session, messageId, peek.content(), all.length, peek.sentLen());
        } else {
            // 节流合并：新增在会话状态里累积，下轮一拍送全量（只降帧率不损内容）
            metrics.count(METRIC_THROTTLE_MERGE, "botKey", session.botKey);
        }
    }

    /** 刷新帧（缓冲全量，替换语义）：ack 成功才 advance 推送位点；失败下轮重推全量（幂等） */
    private void sendRefresh(WsBotConnection connection, ActiveSession session,
                             String messageId, String content, int totalBytes, long sentBefore) {
        session.inFlight = true;
        long sentAt = clock.getAsLong();
        int deltaBytes = utf8Length(content);
        connection.send(session.reqId, WsFrames.respondStream(session.reqId, messageId, content, false))
                .whenComplete((ack, err) -> {
                    session.inFlight = false;
                    boolean ok = err == null && ack != null && ack.ok();
                    metrics.count(METRIC_PUSH_FRAMES, "botKey", session.botKey,
                            "type", "refresh", "result", ok ? "ok" : "fail");
                    streamFrameAudit.record(session.botKey, messageId, session.reqId,
                            StreamFrameAudit.TYPE_REFRESH, deltaBytes, sentBefore,
                            ok ? (long) totalBytes : sentBefore, ok,
                            clock.getAsLong() - sentAt, ok ? null : StreamFrameAudit.errText(ack, err), 0);
                    if (ok) {
                        session.lastPushAt = clock.getAsLong();
                        streamSessionManager.advance(messageId, totalBytes);
                    }
                });
    }

    /** 终帧（finish=true，直发不节流）：content=**当前缓冲全量**（>单帧上限截前 20KB；替换语义下
     *  定稿气泡全文，严禁空串——空=清空用户已见内容，E5c）；ack 成功 → finalAck=1 + 归档 + 出清单；
     *  连败 {@link #FINAL_FAIL_LIMIT} 次 → 出清单 + orphan 墓碑 + orphan_dropped 审计。
     *  archiveContent 与帧内容分离：恒取会话完整缓冲 */
    private void sendFinalize(WsBotConnection connection, ActiveSession session,
                              String messageId, String content, String archiveContent, String type,
                              Long sentBefore, int droppedBytes) {
        session.inFlight = true;
        long sentAt = clock.getAsLong();
        int deltaBytes = utf8Length(content);
        connection.send(session.reqId, WsFrames.respondStream(session.reqId, messageId, content, true))
                .whenComplete((ack, err) -> {
                    session.inFlight = false;
                    boolean ok = err == null && ack != null && ack.ok();
                    metrics.count(METRIC_PUSH_FRAMES, "botKey", session.botKey,
                            "type", type, "result", ok ? "ok" : "fail");
                    Long sentAfter = sentBefore == null ? null
                            : (ok ? sentBefore + deltaBytes : sentBefore);
                    streamFrameAudit.record(session.botKey, messageId, session.reqId, type,
                            deltaBytes, sentBefore, sentAfter, ok,
                            clock.getAsLong() - sentAt, ok ? null : StreamFrameAudit.errText(ack, err), droppedBytes);
                    if (ok) {
                        active.remove(messageId);
                        session.finalFailCount = 0;
                        // 终帧收口证实（护栏②认领依据）：best-effort，缺失=下次切换重认领一次、护栏自限
                        streamSessionManager.markFinalAck(messageId, "1");
                        // 内容归档·出·流式终态
                        archiveStreamFinish(messageId, session, archiveContent, type);
                        return;
                    }
                    if (++session.finalFailCount >= FINAL_FAIL_LIMIT) {
                        active.remove(messageId);
                        // orphan 墓碑：防后续每次切换重复认领+连败+审计
                        streamSessionManager.markFinalAck(messageId, "orphan");
                        auditLogger.log(AuditEvent.builder()
                                .action(AuditAction.WS_EVENT.getCode())
                                .result("orphan_dropped")
                                .botKey(session.botKey)
                                .messageId(messageId)
                                .context(Map.of("type", type, "failCount",
                                        String.valueOf(session.finalFailCount)))
                                .build());
                        log.warn("终帧连败 {} 次出清单（气泡或已被平台掐断，orphan 墓碑防重复认领）"
                                + "messageId={} botKey={} type={}", session.finalFailCount,
                                messageId, session.botKey, type);
                    }
                    // 未达连败上限：下轮 tick 重试同终帧（同内容幂等）
                });
    }

    /** 流式终态归档（longconn 侧）：元数据经 msgid 索引 best-effort 补齐（chatId/userId）；恒不抛 */
    private void archiveStreamFinish(String messageId, ActiveSession session,
                                     String fullContent, String outcome) {
        try {
            var info = messageIdIndex.loadBatch(List.of(messageId)).get(messageId);
            final String chatId = info == null ? "" : info.chatId();
            final String userId = info == null ? "" : info.userId();
            botConfigRegistry.getBot(session.botKey).ifPresent(bot ->
                    archiveRecorder.recordStreamFinish(bot, messageId, "", chatId, userId,
                            fullContent, outcome));
        } catch (Exception e) {
            log.debug("流式终态归档异常（best-effort）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /** 降级开始：对内存活跃清单全部会话 best-effort 补推繁忙终帧后清空 */
    void closeActiveSessionsOnDegraded() {
        var snapshot = Map.copyOf(active);
        active.clear();
        for (Map.Entry<String, ActiveSession> e : snapshot.entrySet()) {
            ActiveSession session = e.getValue();
            String busy = resolveBusyPrompt(session.botKey);
            int busyBytes = utf8Length(busy);
            connectionRegistry.get(session.botKey).ifPresent(connection -> {
                try {
                    long sentAt = clock.getAsLong();
                    connection.send(session.reqId,
                                    WsFrames.respondStream(session.reqId, e.getKey(), busy, true))
                            .whenComplete((ack, err) -> {
                                boolean ok = err == null && ack != null && ack.ok();
                                metrics.count(METRIC_PUSH_FRAMES, "botKey", session.botKey,
                                        "type", "busy", "result", ok ? "ok" : "fail");
                                streamFrameAudit.record(session.botKey, e.getKey(), session.reqId,
                                        StreamFrameAudit.TYPE_BUSY, busyBytes, null, null, ok,
                                        clock.getAsLong() - sentAt,
                                        ok ? null : StreamFrameAudit.errText(ack, err), 0);
                                if (ok) {
                                    archiveStreamFinish(e.getKey(), session, busy, "degraded_busy");
                                }
                            });
                } catch (Exception ex) {
                    log.warn("降级繁忙终帧推送异常 messageId={}: {}", e.getKey(), ex.getMessage());
                }
            });
        }
        if (!snapshot.isEmpty()) {
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.WS_EVENT.getCode())
                    .result("degraded_busy_final")
                    .context(Map.of("sessions", String.valueOf(snapshot.size())))
                    .build());
            log.warn("降级开始，对 {} 个在途流式会话补推繁忙终帧", snapshot.size());
        }
    }

    /** busy 文案（bot 覆盖 → 全局 → 内置） */
    private String resolveBusyPrompt(String botKey) {
        return botConfigRegistry.getBot(botKey)
                .map(bot -> promptTemplates.resolve(bot.prompts(), PromptKey.BUSY))
                .orElseGet(() -> promptTemplates.resolve(null, PromptKey.BUSY));
    }

    /** 单帧全量截前 20KB 至官方上限（替换语义下截断**尾部**——气泡只显示头段，尾部内容丢弃；
     *  残缺尾字符由 UTF-8 解码替换，已知限制）+ WARN */
    private String cappedHead(String content) {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        int max = maxContentBytes();
        if (bytes.length <= max) {
            return content;
        }
        log.warn("流式全量超单帧上限 {}B，截前推送（尾部丢弃，归档仍取完整缓冲）原长 {}B", max, bytes.length);
        return new String(bytes, 0, max, StandardCharsets.UTF_8);
    }

    private int maxContentBytes() {
        return relayProperties.getLongconn().getStreamContentMaxBytes();
    }

    private long throttleMillis() {
        return relayProperties.getLongconn().getPushThrottleMillis();
    }

    private static int utf8Length(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    private static long millis(int seconds) {
        return seconds * 1000L;
    }
}
