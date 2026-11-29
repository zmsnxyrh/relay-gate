package com.relaygate.core.pipeline;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.archive.ArchiveCapturePoint;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptKey;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.core.dedup.MsgIdDeduper;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.core.ratelimit.RateLimiter;
import com.relaygate.queue.MessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * 入站管道编排：防重放 → msgid 去重查询 → 类型白名单 → 大小限制 → 四级限流 → 入队；
 * 各拦截点就地写审计（含拦截原因与触发维度），入队成功补写终态审计并置位去重键（v2.3 A3/v2.4）。
 *
 * <p>去重键时序：入站仅「查」；「置位」发生在入队成功（XADD 或 WAL fsync）之后——
 * 先置位后入队会在「SETNX 与入队之间崩溃」窗口内让企微重试被去重键吞掉而丢消息。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IngestPipeline {

    /** 防重放窗口（秒） */
    static final long REPLAY_WINDOW_SECONDS = 300;

    /** 全局配置 */
    private final com.relaygate.config.RelayProperties relayProperties;

    /** bot 配置注册中心 */
    private final com.relaygate.config.BotConfigRegistry botConfigRegistry;

    /** msgid 去重 */
    private final MsgIdDeduper deduper;

    /** 四级限流 */
    private final RateLimiter rateLimiter;

    /** 入队 */
    private final MessageProducer producer;

    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 提示文案 */
    private final PromptTemplates promptTemplates;

    /** 指标 */
    private final RelayMetrics metrics;

    /**
     * 处理一条归一化消息。
     *
     * @param message 归一化消息（messageId 由本方法生成并回填）
     * @return 处理结果（accepted 携带 messageId/seq；拦截携带 reason/prompt）
     * @throws RelayException WAL_WRITE_FAILED：Redis 与 WAL 均不可写（调用方回 500，企微重试）
     */
    public IngestOutcome process(UnifiedMessage message) {
        return process(message, null);
    }

    /**
     * 处理一条归一化消息（可预分配 messageId）。
     *
     * <p><b>v2.9.1 竞态修复</b>：XADD 对消费者可见的瞬间，消息就可能被投递 agent 并
     * append——流式会话 create 晚于 XADD 会撞 SESSION_NOT_FOUND（v2.8 的 WAIT 300ms 将该
     * 竞态窗口从微秒级放大到必现）。故流式占位侧须<b>预分配 messageId 并在 process 之前
     * create 会话</b>（拦截时孤儿空会话由空闲 120s 自动 finish + TTL 自清，无害）。</p>
     *
     * @param message             归一化消息
     * @param preassignedMessageId 预分配投递ID（null=内部生成）
     */
    public IngestOutcome process(UnifiedMessage message, String preassignedMessageId) {
        String messageId = preassignedMessageId != null
                ? preassignedMessageId
                : UUID.randomUUID().toString().replace("-", "");
        UnifiedMessage msg = withMessageId(message, messageId);

        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.RECEIVE.getCode())
                .result("ok")
                .botKey(msg.botKey())
                .msgId(msg.msgId())
                .messageId(messageId)
                .chatId(msg.chatId())
                .userId(msg.userId())
                .context(Map.of("msg_type", String.valueOf(msg.msgType()), "ts", String.valueOf(msg.ts())))
                .build());
        metrics.count("relay_ingest_total", "botKey", msg.botKey());

        // ① 防重放：仅 ±5min 窗口校验，窗口内重复（含企微合法重试）放行至 msgid 去重
        long nowSeconds = System.currentTimeMillis() / 1000;
        if (Math.abs(nowSeconds - msg.ts()) > REPLAY_WINDOW_SECONDS) {
            return intercept(msg, InterceptReason.ANTI_REPLAY, null, null,
                    Map.of("ts", String.valueOf(msg.ts()), "driftSeconds", String.valueOf(nowSeconds - msg.ts())));
        }

        // ② msgid 去重查询（fail-open：Redis 故障视为未重复继续降级入队，v2.4）
        if (deduper.isDuplicate(msg.botKey(), msg.msgId())) {
            return intercept(msg, InterceptReason.DUPLICATED, null, null, Map.of());
        }

        // ③ 类型白名单（命中静默：多媒体 v1 不放行）
        BotRuntimeConfig bot = botConfigRegistry.getBot(msg.botKey())
                .orElseThrow(() -> new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + msg.botKey()));
        if (!bot.allowedMsgTypes().contains(msg.msgType())) {
            return intercept(msg, InterceptReason.TYPE_FILTERED, null, null,
                    Map.of("msg_type", String.valueOf(msg.msgType())));
        }

        // ④ 大小限制（超限回提示「消息过长」）
        int sizeBytes = messageSizeBytes(msg);
        if (sizeBytes > relayProperties.getMaxMessageSizeBytes()) {
            String prompt = promptTemplates.resolve(bot.prompts(), PromptKey.TOO_LARGE);
            return intercept(msg, InterceptReason.SIZE_EXCEEDED, null, prompt,
                    Map.of("sizeBytes", String.valueOf(sizeBytes)));
        }

        // ⑤ 四级限流（超限回提示「繁忙」）
        RateLimiter.AcquireResult rate = rateLimiter.tryAcquire(msg.botKey(), msg.chatId(), msg.userId());
        if (!rate.allowed()) {
            String prompt = promptTemplates.resolve(bot.prompts(), PromptKey.BUSY);
            return intercept(msg, InterceptReason.RATE_LIMITED, rate.exceededLayer(), prompt,
                    Map.of("level", rate.exceededLayer().getCode()));
        }

        // ⑥ 入队：XADD 成功（或 WAL fsync 完成）才 ACK；去重键随入队成功置位（v2.3 A1）
        MessageProducer.EnqueueResult enqueued = producer.enqueue(msg);
        deduper.markProcessed(msg.botKey(), msg.msgId());
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.ACK.getCode())
                .result(enqueued.viaWal() ? "wal" : "xadd")
                .botKey(msg.botKey())
                .msgId(msg.msgId())
                .messageId(messageId)
                .chatId(msg.chatId())
                .userId(msg.userId())
                .context(Map.of("seq", String.valueOf(enqueued.seq()), "sizeBytes", String.valueOf(sizeBytes)))
                .build());
        // 内容归档·入·入队成功：fail-closed 时写失败抛出→上层回 500 企微重试（未留痕不 ACK）
        archiveRecorder.recordInbound(msg, messageId, ArchiveCapturePoint.ENQUEUED,
                enqueued.viaWal() ? "wal" : null);
        return IngestOutcome.accepted(messageId, enqueued.seq(), enqueued.viaWal());
    }

    /** 拦截点就地审计 + 指标（静默/提示由 reason 区分）+ 内容归档 */
    private IngestOutcome intercept(UnifiedMessage msg, InterceptReason reason,
                                    com.relaygate.core.ratelimit.RateLevel level, String prompt,
                                    Map<String, String> extraContext) {
        Map<String, String> context = new HashMap<>(extraContext);
        context.putIfAbsent("msg_type", String.valueOf(msg.msgType()));
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.INTERCEPT.getCode())
                .result(reason.getCode())
                .botKey(msg.botKey())
                .msgId(msg.msgId())
                .messageId(msg.messageId())
                .chatId(msg.chatId())
                .userId(msg.userId())
                .reason(reason.getCode())
                .level(level == null ? null : level.getCode())
                .context(context)
                .build());
        metrics.count("relay_intercept_total", "reason", reason.getCode(), "botKey", msg.botKey());
        if (reason != InterceptReason.DUPLICATED) {
            archiveRecorder.recordInbound(msg, null, capturePointOf(reason), reason.getCode());
        }
        log.debug("拦截 botKey={} msgId={} reason={} level={}", msg.botKey(), msg.msgId(), reason, level);
        return IngestOutcome.intercepted(reason, level, prompt);
    }

    /** 拦截原因 → 归档捕获点 */
    private static ArchiveCapturePoint capturePointOf(InterceptReason reason) {
        return switch (reason) {
            case ANTI_REPLAY -> ArchiveCapturePoint.REJECTED_REPLAY;
            case TYPE_FILTERED -> ArchiveCapturePoint.REJECTED_TYPE;
            case SIZE_EXCEEDED -> ArchiveCapturePoint.REJECTED_OVERSIZE;
            case RATE_LIMITED -> ArchiveCapturePoint.REJECTED_RATE_LIMIT;
            case DUPLICATED -> throw new IllegalArgumentException("去重命中不归档内容");
        };
    }

    /** 消息体大小（字节）：content + raw 双口径求和（raw 恒存，按全量预算判超） */
    private static int messageSizeBytes(UnifiedMessage msg) {
        int content = msg.content() == null ? 0 : msg.content().getBytes(StandardCharsets.UTF_8).length;
        int raw = msg.raw() == null ? 0 : msg.raw().getBytes(StandardCharsets.UTF_8).length;
        return content + raw;
    }

    /** record 不可变：以新实例回填 messageId */
    private static UnifiedMessage withMessageId(UnifiedMessage src, String messageId) {
        return new UnifiedMessage(src.botKey(), src.type(), src.corpId(), src.chatId(), src.userId(),
                src.msgType(), src.content(), src.msgId(), messageId, src.seq(),
                src.responseUrl(), src.reqId(), src.raw(), src.ts(), src.tsSource());
    }
}
