package com.relaygate.longconn;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.normalize.SmartBotNormalizer;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptKey;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.core.pipeline.IngestOutcome;
import com.relaygate.core.pipeline.IngestPipeline;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 长连接接入适配器。
 *
 * <p><b>ACK 纪律平移（红线）</b>：长连接无「应答=停止重试」语义——<b>先落盘（XADD 成功或 WAL fsync）
 * 再推流式首帧占位</b>；落盘失败不推任何应答帧 + 审计告警。WS body 字段与 webhook 明文 JSON 同构，
 * 归一化复用 {@link SmartBotNormalizer}，仅额外透传 headers.req_id。</p>
 *
 * <p>降级兜底反转：降级期对 longconn 流式 bot 的消息事件直接推「繁忙」终帧
 * （一条 respond 非占位，消息本体已走 WAL 照常投递）；拦截提示（超长/限流）载体从被动应答体
 * 变为主动推 respond，文案模板复用。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LongConnIngestAdapter {

    /** 推帧指标名 */
    static final String METRIC_PUSH_FRAMES = "relay_longconn_push_frames_total";

    /** 首帧气泡推送重试上限/间隔 */
    static final int FIRST_FRAME_MAX_ATTEMPTS = 5;

    /** 首帧重试间隔（单测可调） */
    long firstFrameRetryDelayMillis = 2_000;

    private final SmartBotNormalizer normalizer;
    private final IngestPipeline pipeline;
    private final StreamSessionManager streamSessionManager;
    private final StreamPusher streamPusher;
    private final WsConnectionRegistry connectionRegistry;
    private final PromptTemplates promptTemplates;
    private final DegradedState degradedState;
    private final AuditLogger auditLogger;
    private final RelayMetrics metrics;
    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;
    /** 逐帧出站审计 */
    private final StreamFrameAudit streamFrameAudit;

    /**
     * 消息回调帧（aibot_msg_callback）：归一化 → 管道 → 按结果推帧。
     */
    public void handleMessage(BotRuntimeConfig bot, WsFrame frame) {
        if (frame.body() == null) {
            log.warn("长连接消息帧缺 body botKey={}", bot.botKey());
            return;
        }
        UnifiedMessage message;
        try {
            message = withReqId(normalizer.normalize(frame.body().toString(), bot), frame.reqId());
        } catch (RelayException e) {
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.IGNORED_EVENT.getCode())
                    .result("longconn_bad_body")
                    .botKey(bot.botKey())
                    .context(Map.of("error", String.valueOf(e.getMessage())))
                    .build());
            return;
        }
        IngestOutcome outcome;
        // v2.9.1 竞态修复：流式 bot 预分配 messageId 并把会话 create 前置到 process（XADD）之前——
        // XADD 对消费者可见即可能被投递→append，create 晚于 XADD 会撞 SESSION_NOT_FOUND
        // （v2.8 WAIT 300ms 放大该窗口至必现）；拦截时孤儿空会话由空闲 120s 自动 finish + TTL 自清
        String preassignedMessageId = null;
        if (bot.streaming() && degradedState.isRedisHealthy()) {
            preassignedMessageId = WsFrames.newReqId();
            streamSessionManager.create(preassignedMessageId);
        }
        try {
            outcome = pipeline.process(message, preassignedMessageId);
        } catch (RelayException e) {
            // WAL_WRITE_FAILED：Redis 与 WAL 均不可写——不推任何应答帧
            metrics.count("relay_longconn_persist_fail_total", "botKey", bot.botKey());
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.WS_EVENT.getCode())
                    .result("persist_fail_no_frame")
                    .botKey(bot.botKey())
                    .msgId(message.msgId())
                    .context(Map.of("error", String.valueOf(e.getMessage())))
                    .build());
            log.error("长连接消息落盘失败，不推应答帧 botKey={} msgId={}: {}",
                    bot.botKey(), message.msgId(), e.getMessage());
            return;
        }

        if (!outcome.accepted()) {
            // 拦截：超长/限流回提示（载体反转：主动推 respond）；去重/类型过滤/防重放静默（管道已审计）
            if (outcome.prompt() != null) {
                pushText(bot, frame.reqId(), outcome.prompt());
                // 内容归档·出·系统提示
                archiveRecorder.recordSystemPrompt(bot, message.chatId(), message.userId(),
                        outcome.prompt());
            }
            return;
        }

        if (!bot.streaming()) {
            return;   // 非流式：无应答帧（对齐 webhook 空应答）
        }
        if (!degradedState.isRedisHealthy()) {
            // 降级期：直接推繁忙终帧——会话状态不可建，气泡即起即收
            String busy = promptTemplates.resolve(bot.prompts(), PromptKey.BUSY);
            pushStream(bot, frame.reqId(), outcome.messageId(), busy, true, "busy");
            return;
        }
        // 正常：先落盘（process 已返回）→ 推首帧占位 → 注册推送清单（会话已前置建好，v2.9.1）
        pushStream(bot, frame.reqId(), outcome.messageId(), "", false, "first");
    }

    /**
     * 事件回调帧（aibot_event_callback，非 disconnected_event）：
     * enter_chat → 欢迎语 5s 窗口内模板直回；其余静默+审计留痕。
     */
    public void handleEvent(BotRuntimeConfig bot, WsFrame frame) {
        String eventType = WsFrames.eventType(frame);
        if (WsFrames.EVENT_ENTER_CHAT.equals(eventType)) {
            String welcome = promptTemplates.resolve(bot.prompts(), PromptKey.WELCOME);
            if (welcome == null || welcome.isBlank()) {
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.WS_EVENT.getCode())
                        .result("enter_chat_no_welcome")
                        .botKey(bot.botKey())
                        .build());
                return;
            }
            push(bot, frame.reqId(), WsFrames.respondWelcome(frame.reqId(), welcome), "welcome");
            return;
        }
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.IGNORED_EVENT.getCode())
                .result("longconn_event")
                .botKey(bot.botKey())
                .context(Map.of("eventtype", eventType))
                .build());
    }

    /** 主动推文本 respond */
    private void pushText(BotRuntimeConfig bot, String reqId, String content) {
        push(bot, reqId, WsFrames.respondText(reqId, content), "prompt");
    }

    /** 主动推流式帧；首帧 ack 成功后注册推送清单（刷新/收尾由 StreamPusher 驱动）。
     *  首帧（type=first）带有限重试：注册表未就绪（Pod 启动窗口）或 ack 失败时延迟重试——
     *  气泡没挂上=该消息无流可挂、后续 send 永远 846608，不能静默放弃 */
    private void pushStream(BotRuntimeConfig bot, String reqId, String messageId,
                            String content, boolean finish, String frameType) {
        if (StreamFrameAudit.TYPE_FIRST.equals(frameType)) {
            attemptFirstFrame(bot, reqId, messageId, 1);
            return;
        }
        connectionRegistry.get(bot.botKey()).ifPresentOrElse(
                connection -> {
                    long sentAt = System.currentTimeMillis();
                    int deltaBytes = StreamFrameAudit.utf8Length(content);
                    connection.send(reqId, WsFrames.respondStream(reqId, messageId, content, finish))
                            .whenComplete((ack, err) -> recordFrameResult(bot, messageId, frameType,
                                    reqId, deltaBytes, System.currentTimeMillis() - sentAt, ack, err));
                },
                () -> log.warn("推送帧时本 Pod 不持有连接 botKey={} type={}", bot.botKey(), frameType));
    }

    /** 首帧气泡推送（含重试）：ack 成功 → 注册推送清单；失败/未持连 → 有限次延迟重试，耗尽审计 push_fail */
    private void attemptFirstFrame(BotRuntimeConfig bot, String reqId, String messageId, int attempt) {
        connectionRegistry.get(bot.botKey()).ifPresentOrElse(
                connection -> {
                    long sentAt = System.currentTimeMillis();
                    connection.send(reqId, WsFrames.respondStream(reqId, messageId, "", false))
                            .whenComplete((ack, err) -> {
                                boolean ok = err == null && ack != null && ack.ok();
                                metrics.count(METRIC_PUSH_FRAMES, "botKey", bot.botKey(),
                                        "type", "first", "result", ok ? "ok" : "fail");
                                // 逐帧出站审计：每次实际发起的尝试各一条（含重试失败拍）
                                streamFrameAudit.record(bot.botKey(), messageId, reqId,
                                        StreamFrameAudit.TYPE_FIRST, 0, 0L, 0L, ok,
                                        System.currentTimeMillis() - sentAt,
                                        ok ? null : StreamFrameAudit.errText(ack, err), 0);
                                if (ok) {
                                    streamPusher.register(messageId, bot.botKey(), reqId);
                                    return;
                                }
                                retryFirstFrameOrFail(bot, reqId, messageId, attempt,
                                        err != null ? String.valueOf(err.getMessage())
                                                : String.valueOf(ack == null ? "?" : ack.errmsg()));
                            });
                },
                () -> retryFirstFrameOrFail(bot, reqId, messageId, attempt, "registry_not_ready"));
    }

    /** 首帧重试（延迟执行）或耗尽审计；重试帧以空内容 create 同 stream.id——追加语义下无副作用 */
    private void retryFirstFrameOrFail(BotRuntimeConfig bot, String reqId, String messageId,
                                       int attempt, String error) {
        if (attempt < FIRST_FRAME_MAX_ATTEMPTS) {
            log.info("首帧气泡推送未成（第 {}/{} 次，{}ms 后重试）botKey={} messageId={}: {}",
                    attempt, FIRST_FRAME_MAX_ATTEMPTS, firstFrameRetryDelayMillis,
                    bot.botKey(), messageId, error);
            CompletableFuture.delayedExecutor(firstFrameRetryDelayMillis, TimeUnit.MILLISECONDS)
                    .execute(() -> {
                        try {
                            attemptFirstFrame(bot, reqId, messageId, attempt + 1);
                        } catch (Exception e) {
                            log.warn("首帧气泡重试异常（放弃）messageId={}: {}", messageId, e.getMessage());
                        }
                    });
            return;
        }
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.WS_EVENT.getCode())
                .result("push_fail")
                .botKey(bot.botKey())
                .messageId(messageId)
                .context(Map.of("type", "first", "error", error, "attempts",
                        String.valueOf(FIRST_FRAME_MAX_ATTEMPTS)))
                .build());
        log.warn("首帧气泡推送 {} 次耗尽（该消息无气泡流，send 将 846608）botKey={} messageId={}: {}",
                FIRST_FRAME_MAX_ATTEMPTS, bot.botKey(), messageId, error);
    }

    /** 帧推送结果记录（指标 + 逐帧出站审计 + 失败审计；首帧的成功注册在 attemptFirstFrame 内） */
    private void recordFrameResult(BotRuntimeConfig bot, String messageId, String frameType,
                                   String reqId, int deltaBytes, long ackMillis,
                                   WsFrame.Ack ack, Throwable err) {
        boolean ok = err == null && ack != null && ack.ok();
        metrics.count(METRIC_PUSH_FRAMES, "botKey", bot.botKey(),
                "type", frameType, "result", ok ? "ok" : "fail");
        streamFrameAudit.record(bot.botKey(), messageId, reqId, frameType, deltaBytes,
                null, null, ok, ackMillis, ok ? null : StreamFrameAudit.errText(ack, err), 0);
        if (ok) {
            return;
        }
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.WS_EVENT.getCode())
                .result("push_fail")
                .botKey(bot.botKey())
                .messageId(messageId)
                .context(Map.of("type", frameType,
                        "error", err != null ? String.valueOf(err.getMessage())
                                : String.valueOf(ack == null ? "?" : ack.errmsg())))
                .build());
    }

    /** 出站发送 + 指标/审计（fire-and-forget：ack 结果仅记录） */
    private void push(BotRuntimeConfig bot, String reqId, String json, String frameType) {
        connectionRegistry.get(bot.botKey()).ifPresentOrElse(
                connection -> connection.send(reqId, json)
                        .whenComplete((ack, err) -> {
                            boolean ok = err == null && ack != null && ack.ok();
                            metrics.count(METRIC_PUSH_FRAMES, "botKey", bot.botKey(),
                                    "type", frameType, "result", ok ? "ok" : "fail");
                            if (!ok) {
                                auditLogger.log(AuditEvent.builder()
                                        .action(AuditAction.WS_EVENT.getCode())
                                        .result("push_fail")
                                        .botKey(bot.botKey())
                                        .context(Map.of("type", frameType,
                                                "error", err != null ? String.valueOf(err.getMessage())
                                                        : String.valueOf(ack == null ? "?" : ack.errmsg())))
                                        .build());
                            }
                        }),
                () -> log.warn("推送帧时本 Pod 不持有连接 botKey={} type={}", bot.botKey(), frameType));
    }

    /** record 不可变：以新实例回填 reqId */
    private static UnifiedMessage withReqId(UnifiedMessage src, String reqId) {
        return new UnifiedMessage(src.botKey(), src.type(), src.corpId(), src.chatId(), src.userId(),
                src.msgType(), src.content(), src.msgId(), src.messageId(), src.seq(),
                src.responseUrl(), reqId, src.raw(), src.ts(), src.tsSource());
    }
}
