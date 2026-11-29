package com.relaygate.sender;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.RelayProperties;
import com.relaygate.longconn.LongConnResponder;
import com.relaygate.longconn.WsFrame;
import com.relaygate.longconn.WsFrames;
import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * send 通道实现：
 * <ul>
 *   <li><b>webhook bot</b>：relay:msgid:{messageId} GETDEL 原子一次性 → 先置 used 墓碑再出站
 *   （失败不复活 = at-most-once，response_url 无幂等语义、双发不可接受）</li>
 *   <li><b>longconn bot</b>（索引 mode=longconn）：GETDEL 认领 → 本 Pod 持连经 WS aibot_respond_msg
 *   直发（req_id 透传）→ <b>平台 ack 成功才置墓碑（消耗点=平台确认）</b>；写出失败<b>复活索引</b>返回
 *   503 不消耗、agent 可重试（=at-least-once，与 webhook 为有意不对称，v2.6：毫秒窗重复优于静默丢失）。
 *   帧式按 bot 判型：流式 bot 发 stream 终帧（复用入站气泡流
 *   id=messageId）、平台回 40008 降级 text；非流式 bot 沿用 text 帧。
 *   多 Pod 下非持主 Pod 按 lease 持有者 + peer 模板转发持主 Pod 同步执行（防环；转发失败 503 兜底）</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SendServiceImpl implements SendService {

    /** peer 转发标记头（防环） */
    static final String FORWARD_HEADER = "X-Relay-Forward";

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** bot 配置注册中心 */
    private final BotConfigRegistry botConfigRegistry;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 鉴权 */
    private final ApiKeyGuard apiKeyGuard;

    /** 长连接出站门面 */
    private final LongConnResponder longConnResponder;

    /** 全局配置（peer 模板/longconn TTL） */
    private final RelayProperties relayProperties;

    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** 出站客户端（response_url / peer 转发） */
    private final RestClient restClient = buildClient();

    @Override
    public void send(SendRequest request, String apiKey, boolean forwarded) {
        if (!degradedState.isRedisHealthy()) {
            throw new RelayException(ErrorCode.DEGRADED, "Redis 降级期 send 不可用");
        }
        String messageId = request.messageId();
        String indexKey = RedisKeys.messageId(messageId);
        String value;
        try {
            // GETDEL：一次性认领（webhook 即消耗；longconn 失败可复活，见下）
            value = redisTemplate.opsForValue().getAndDelete(indexKey);
        } catch (Exception e) {
            degradedState.markRedisDown("send 寻址读取异常: " + e.getMessage());
            throw new RelayException(ErrorCode.DEGRADED, "send 寻址读取失败", e);
        }
        if (value == null) {
            // 区分已用/过期
            if (Boolean.TRUE.equals(redisTemplate.hasKey(RedisKeys.messageIdUsed(messageId)))) {
                throw new RelayException(ErrorCode.RESPONSE_URL_USED, "messageId=" + messageId);
            }
            metrics.count("relay_send_total", "result", "expired");
            throw new RelayException(ErrorCode.RESPONSE_URL_EXPIRED, "messageId=" + messageId);
        }
        IndexEntry entry = parseIndex(value);
        BotRuntimeConfig bot = botConfigRegistry.getBot(entry.botKey())
                .orElseThrow(() -> new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + entry.botKey()));
        apiKeyGuard.requireKey(bot, apiKey);

        if (entry.isLongconn()) {
            sendViaLongConn(request, entry, bot, messageId, value, apiKey, forwarded);
            return;
        }

        if (entry.responseUrl() == null || entry.responseUrl().isBlank()) {
            // 自建应用无 response_url：send 通道不适用（走 push）
            throw new RelayException(ErrorCode.BAD_REQUEST,
                    "botKey=" + entry.botKey() + " 无 response_url（自建应用请走 push 通道）");
        }

        // webhook：先置 used 墓碑（出站失败不复活，防双发）
        try {
            redisTemplate.opsForValue().set(RedisKeys.messageIdUsed(messageId), "1", Duration.ofHours(1));
        } catch (Exception e) {
            log.warn("used 墓碑写入失败（继续发送，重复风险由一次性删除兜底）: {}", e.getMessage());
        }
        try {
            restClient.post()
                    .uri(entry.responseUrl())
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(buildOutboundBody(request))
                    .retrieve()
                    .toBodilessEntity();
            metrics.count("relay_send_total", "result", "ok");
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.SEND.getCode())
                    .result("ok")
                    .botKey(entry.botKey())
                    .messageId(messageId)
                    .context(Map.of("send_content", request.content()))
                    .build());
            // 内容归档·出·send 成功
            archiveRecorder.recordReply(bot, com.relaygate.archive.ArchiveCapturePoint.REPLY_SEND,
                    "", messageId, entry.chatId(), entry.userId(), request.msgType(), request.content());
        } catch (Exception e) {
            metrics.count("relay_send_total", "result", "fail");
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.SEND.getCode())
                    .result("fail")
                    .botKey(entry.botKey())
                    .messageId(messageId)
                    .reason(ErrorCode.WECOM_API_FAILED.getCode() + "")
                    .context(Map.of("error", String.valueOf(e.getMessage())))
                    .build());
            throw new RelayException(ErrorCode.WECOM_API_FAILED,
                    "response_url 出站失败 messageId=" + messageId, e);
        }
    }

    // ------------------------------------------------------------------
    // longconn：经 WS aibot_respond_msg 直发（消耗点=平台 ack）
    // ------------------------------------------------------------------

    private void sendViaLongConn(SendRequest request, IndexEntry entry, BotRuntimeConfig bot,
                                 String messageId, String claimedValue, String apiKey, boolean forwarded) {
        if (longConnResponder.holdsConnection(bot.botKey())) {
            ReplyAttempt attempt;
            try {
                // future 自带 requestTimeout 超时；HTTP 线程（虚拟）阻塞等待可接受
                attempt = respondViaLongConn(bot, entry, request, messageId).join();
            } catch (CompletionException e) {
                restoreIndex(messageId, claimedValue);
                metrics.count("relay_send_total", "result", "ws_fail");
                throw new RelayException(ErrorCode.WS_UNAVAILABLE,
                        "长连接写出失败（凭据未消耗，可重试）messageId=" + messageId
                                + ": " + String.valueOf(e.getCause() == null ? e.getMessage() : e.getCause().getMessage()), e);
            }
            WsFrame.Ack ack = attempt.ack();
            if (ack == null || !ack.ok()) {
                restoreIndex(messageId, claimedValue);
                metrics.count("relay_send_total", "result", "ws_fail");
                throw new RelayException(ErrorCode.WS_UNAVAILABLE,
                        "平台拒绝回复 errcode=" + (ack == null ? "?" : ack.errcode())
                                + " frame=" + (attempt.viaStream() ? "stream" : "text")
                                + "（凭据未消耗，可重试）messageId=" + messageId);
            }
            if (attempt.viaStream()) {
                // 气泡流已由 send 终帧定稿：收口会话，防 StreamPusher 其后对同一气泡补发空内容终帧
                longConnResponder.closeStream(messageId, request.content());
            }
            consumeLongconn(messageId, bot, request);
            // 内容归档·出·send 成功
            archiveRecorder.recordReply(bot, com.relaygate.archive.ArchiveCapturePoint.REPLY_SEND,
                    "", messageId, entry.chatId(), entry.userId(), request.msgType(), request.content());
            return;
        }
        if (forwarded) {
            // 转发请求已到非持主 Pod：切主窗口，不二次转发（防环）
            restoreIndex(messageId, claimedValue);
            metrics.count("relay_send_total", "result", "ws_fail");
            throw new RelayException(ErrorCode.WS_UNAVAILABLE,
                    "转发到达非持主 Pod（切主窗口）messageId=" + messageId);
        }
        String owner = longConnResponder.ownerInstanceId(bot.botKey());
        String template = relayProperties.getLongconn().getPeerUrlTemplate();
        if (owner == null || template == null || template.isBlank()) {
            restoreIndex(messageId, claimedValue);
            metrics.count("relay_send_total", "result", "ws_fail");
            throw new RelayException(ErrorCode.WS_UNAVAILABLE,
                    "本 Pod 不持连且无法 peer 转发（owner=" + String.valueOf(owner)
                            + "，peer-url-template 未配或 lease 缺失）messageId=" + messageId);
        }
        forwardToPeer(template.replace("{instanceId}", owner), request, apiKey, messageId, claimedValue);
    }

    /**
     * longconn 回复帧式：
     * <ul>
     *   <li><b>流式 bot</b>：对入站时已挂的「思考中」气泡流发 <b>stream 终帧</b>——stream.id 复用 messageId
     *   （入站首帧即以 messageId 为流 id），content 传全文
     *   、finish=true、严禁空串（空=清空气泡，E5c）。仅支持流式回复的智能机器人
     *   拒收 text 型 respond 帧（errcode {@link WsFrames#ERRCODE_ILLEGAL_MSGTYPE}）；平台对 stream 终帧
     *   仍回 40008 时降级 text 帧（text 型 bot 兜底，行为同改前）</li>
     *   <li><b>非流式 bot</b>：入站不挂气泡流，沿用 text 帧——单帧「创建+finish」能否落地未验证
     *   ，不作默认：ack ok 却不落地=把可见的 503 换成静默丢失</li>
     * </ul>
     * 两种帧式均 req_id 透传、同步等平台 ack（写出异常=失败，不降级）。
     */
    private CompletableFuture<ReplyAttempt> respondViaLongConn(BotRuntimeConfig bot, IndexEntry entry,
                                                               SendRequest request, String messageId) {
        if (!bot.streaming()) {
            return longConnResponder.respondText(bot.botKey(), entry.reqId(), request.content())
                    .thenApply(ack -> new ReplyAttempt(ack, false));
        }
        return longConnResponder.respondStream(bot.botKey(), entry.reqId(), messageId, request.content(), true)
                .thenCompose(ack -> {
                    if (ack != null && !ack.ok() && ack.errcode() == WsFrames.ERRCODE_ILLEGAL_MSGTYPE) {
                        log.warn("stream 终帧被平台拒绝 errcode={}，降级 text 帧 messageId={} botKey={}",
                                ack.errcode(), messageId, bot.botKey());
                        return longConnResponder.respondText(bot.botKey(), entry.reqId(), request.content())
                                .thenApply(textAck -> new ReplyAttempt(textAck, false));
                    }
                    return CompletableFuture.completedFuture(new ReplyAttempt(ack, true));
                });
    }

    /** peer 转发：原样转发持主 Pod 的 /api/v1/send（带防环头）；失败复活可重试 */
    private void forwardToPeer(String peerBaseUrl, SendRequest request, String apiKey,
                               String messageId, String claimedValue) {
        // 认领方已 GETDEL：转发失败必须复活，否则凭据被无谓消耗
        try {
            restClient.post()
                    .uri(peerBaseUrl + "/api/v1/send")
                    .header(ApiKeyGuard.HEADER, apiKey)
                    .header(FORWARD_HEADER, "1")
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(request)
                    .retrieve()
                    .toBodilessEntity();
            // 持主 Pod 已消耗凭据（ack 后墓碑）；本侧无需再处理
            metrics.count("relay_send_total", "result", "forwarded");
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.SEND.getCode())
                    .result("forwarded")
                    .botKey(null)
                    .messageId(messageId)
                    .build());
        } catch (Exception e) {
            restoreIndex(messageId, claimedValue);
            metrics.count("relay_send_total", "result", "ws_fail");
            throw new RelayException(ErrorCode.WS_UNAVAILABLE,
                    "peer 转发失败（凭据未消耗，可重试）messageId=" + messageId + ": " + e.getMessage(), e);
        }
    }

    /** longconn 消耗：置 used 墓碑（TTL 对齐 24h 平台窗，v2.6）+ 审计 */
    private void consumeLongconn(String messageId, BotRuntimeConfig bot, SendRequest request) {
        try {
            redisTemplate.opsForValue().set(RedisKeys.messageIdUsed(messageId), "1",
                    Duration.ofHours(relayProperties.getLongconn().getIndexTtlHours()));
        } catch (Exception e) {
            // 墓碑写失败：索引已 GETDEL，重复 send 会得到「过期」——at-most-once 残余，审计留痕
            log.warn("longconn used 墓碑写入失败: {}", e.getMessage());
        }
        metrics.count("relay_send_total", "result", "ok");
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.SEND.getCode())
                .result("ok")
                .botKey(bot.botKey())
                .messageId(messageId)
                .context(Map.of("via", "longconn", "send_content", request.content()))
                .build());
    }

    /** 复活索引（写出失败不消耗，agent 可重试；TTL 取 longconn 窗口口径） */
    private void restoreIndex(String messageId, String value) {
        try {
            redisTemplate.opsForValue().set(RedisKeys.messageId(messageId), value,
                    Duration.ofHours(relayProperties.getLongconn().getIndexTtlHours()));
        } catch (Exception e) {
            log.error("索引复活失败（凭据退化 at-most-once）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /** 企微侧响应体（字段口径以最新文档复核，集中此一处调整） */
    private static String buildOutboundBody(SendRequest request) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", request.msgType());
        Map<String, Object> inner = new HashMap<>();
        inner.put("content", request.content());
        body.put(request.msgType(), inner);
        return MAPPER.writeValueAsString(body);
    }

    private static IndexEntry parseIndex(String value) {
        try {
            JsonNode node = MAPPER.readTree(value);
            String mode = node.path("mode").asText("webhook");
            return new IndexEntry(node.path("botKey").asText(),
                    node.path("responseUrl").asText(),
                    mode,
                    node.path("reqId").asText(null),
                    node.path("chatId").asText(""),
                    node.path("userId").asText(""));
        } catch (Exception e) {
            throw new RelayException(ErrorCode.INTERNAL_ERROR, "寻址索引损坏: " + value, e);
        }
    }

    /** 寻址索引条目 */
    private record IndexEntry(String botKey, String responseUrl, String mode, String reqId,
                              String chatId, String userId) {

        IndexEntry(String botKey, String responseUrl, String mode, String reqId) {
            this(botKey, responseUrl, mode, reqId, "", "");
        }

        boolean isLongconn() {
            return "longconn".equals(mode);
        }
    }

    /** longconn 回复尝试：平台 ack + 该 ack 对应的帧式（viaStream=true 即气泡流已由 send 终帧定稿） */
    private record ReplyAttempt(WsFrame.Ack ack, boolean viaStream) {
    }

    private static RestClient buildClient() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) Duration.ofSeconds(3).toMillis());
        factory.setReadTimeout((int) Duration.ofSeconds(10).toMillis());
        return RestClient.builder().requestFactory(factory).build();
    }
}
