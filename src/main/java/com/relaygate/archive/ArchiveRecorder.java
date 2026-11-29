package com.relaygate.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * 归档记录器：捕获点 → 本地 archive.jsonl（logback 独立 appender）。
 *
 * <p><b>失败语义（设计已定）</b>：默认 best-effort——全链路 catch-all，任何异常只记 debug 日志 +
 * {@code relay_archive_capture_failures_total} 指标，<b>绝不抛回消息管道</b>（磁盘满≠停服，ES/文件
 * 故障不得影响消息收发）；合规极端场景可配 {@code relay.archive.fail-closed}=true：入站归档写失败
 * 抛 {@link ErrorCode#ARCHIVE_WRITE_FAILED}，调用方（管道）按拦截处理回提示。出站消息已发出、
 * 无法拦截，恒 best-effort。</p>
 *
 * <p>去重命中只记轨迹、不归档内容；ts 统一 epoch 毫秒（入站企微秒级
 * 由本类换算，ES mapping epoch_millis，实施方案 2.1）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ArchiveRecorder {

    /** 捕获/失败指标名 */
    static final String METRIC_CAPTURED = "relay_archive_captured_total";
    static final String METRIC_CAPTURE_FAILURES = "relay_archive_capture_failures_total";

    /** 独立 logback logger 名（logback-spring.xml 配置独立滚动 appender，audit 同款） */
    static final String LOGGER_NAME = "ARCHIVE";

    /** Jackson 共享实例（事件序列化，枚举经 @JsonValue 小写） */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 独立 appender logger */
    private final org.slf4j.Logger archiveLog = org.slf4j.LoggerFactory.getLogger(LOGGER_NAME);

    private final RelayProperties relayProperties;
    private final RelayMetrics metrics;

    /**
     * 入站归档。
     * fail-closed 开启且写失败时抛 ARCHIVE_WRITE_FAILED（调用方按拦截处理回提示）。
     *
     * @param message   归一化消息（含明文 content）
     * @param messageId 投递ID（拦截时可为 null）
     * @param point     捕获点（ENQUEUED / REJECTED_*）
     * @param outcome   拦截原因码（入队成功传 null）
     */
    public void recordInbound(UnifiedMessage message, String messageId,
                              ArchiveCapturePoint point, String outcome) {
        record(ArchivedEvent.builder()
                .eventId(Ulid.next())
                .direction(ArchiveDirection.IN)
                .capturePoint(point)
                .channel(ArchiveChannel.MESSAGE)
                .botKey(message.botKey())
                .corpId(message.corpId())
                .botType(message.type().getCode())
                .chatId(nullToEmpty(message.chatId()))
                .userId(nullToEmpty(message.userId()))
                .msgId(nullToEmpty(message.msgId()))
                .messageId(nullToEmpty(messageId))
                .msgType(message.msgType())
                .content(message.content())
                .ts(secondsToMillis(message.ts()))
                .capturedAt(System.currentTimeMillis())
                .outcome(outcome)
                .build(), true);
    }

    /**
     * 出站·流式收尾（正常 finish / 空闲自动 / 10min 强制 / 降级繁忙终帧，四处终态统一到本方法，
     * 实施方案 1.2）：归档拼接后的完整内容，严禁逐 delta。
     */
    public void recordStreamFinish(BotRuntimeConfig bot, String messageId, String msgId,
                                   String chatId, String userId, String fullContent, String outcome) {
        record(ArchivedEvent.builder()
                .eventId(Ulid.next())
                .direction(ArchiveDirection.OUT)
                .capturePoint(ArchiveCapturePoint.REPLY_STREAM_FINISH)
                .channel(ArchiveChannel.MESSAGE)
                .botKey(bot.botKey())
                .corpId(bot.corpId())
                .botType(bot.type().getCode())
                .chatId(nullToEmpty(chatId))
                .userId(nullToEmpty(userId))
                .msgId(nullToEmpty(msgId))
                .messageId(nullToEmpty(messageId))
                .msgType("text")
                .content(fullContent)
                .ts(System.currentTimeMillis())
                .capturedAt(System.currentTimeMillis())
                .outcome(outcome)
                .build(), false);
    }

    /**
     * 出站·一次性回复 / 主动推送成功。
     */
    public void recordReply(BotRuntimeConfig bot, ArchiveCapturePoint point, String msgId,
                            String messageId, String chatId, String userId,
                            String msgType, String content) {
        record(ArchivedEvent.builder()
                .eventId(Ulid.next())
                .direction(ArchiveDirection.OUT)
                .capturePoint(point)
                .channel(ArchiveChannel.MESSAGE)
                .botKey(bot.botKey())
                .corpId(bot.corpId())
                .botType(bot.type().getCode())
                .chatId(nullToEmpty(chatId))
                .userId(nullToEmpty(userId))
                .msgId(nullToEmpty(msgId))
                .messageId(nullToEmpty(messageId))
                .msgType(nullToEmpty(msgType))
                .content(content)
                .ts(System.currentTimeMillis())
                .capturedAt(System.currentTimeMillis())
                .build(), false);
    }

    /**
     * 出站·系统提示。
     */
    public void recordSystemPrompt(BotRuntimeConfig bot, String chatId, String userId, String content) {
        record(ArchivedEvent.builder()
                .eventId(Ulid.next())
                .direction(ArchiveDirection.OUT)
                .capturePoint(ArchiveCapturePoint.SYSTEM_PROMPT)
                .channel(ArchiveChannel.SYSTEM)
                .botKey(bot.botKey())
                .corpId(bot.corpId())
                .botType(bot.type().getCode())
                .chatId(nullToEmpty(chatId))
                .userId(nullToEmpty(userId))
                .msgType("text")
                .content(content)
                .ts(System.currentTimeMillis())
                .capturedAt(System.currentTimeMillis())
                .build(), false);
    }

    /** 底层写入：best-effort catch-all；fail-closed 仅入站（failClosedApplies=true）抛出 */
    void record(ArchivedEvent event, boolean failClosedApplies) {
        try {
            writeLine(MAPPER.writeValueAsString(event));
            metrics.count(METRIC_CAPTURED, "direction", event.getDirection().getCode(),
                    "capturePoint", event.getCapturePoint().getCode());
        } catch (Exception e) {
            metrics.count(METRIC_CAPTURE_FAILURES);
            log.debug("归档写入失败（best-effort 不阻塞主链）eventId={}: {}",
                    event.getEventId(), e.getMessage());
            if (failClosedApplies && relayProperties.getArchive().isFailClosed()) {
                throw new RelayException(ErrorCode.ARCHIVE_WRITE_FAILED,
                        "归档 fail-closed：eventId=" + event.getEventId(), e);
            }
        }
    }

    /** 单行落盘（测试可重写注入故障） */
    void writeLine(String json) {
        archiveLog.info(json);
    }

    /** 企微侧秒级 ts → epoch 毫秒（ES mapping epoch_millis 统一口径） */
    private static long secondsToMillis(Long tsSeconds) {
        return tsSeconds == null ? System.currentTimeMillis() : tsSeconds * 1000L;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
