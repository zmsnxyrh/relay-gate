package com.relaygate.sender;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * push 通道实现：
 * webhook 型——chatId→webhookUrl 映射+
 * 20/min/bot 出站限速（超限透传 45009 语义）；app 型——access_token 缓存 + appchat/send（仅群聊）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PushServiceImpl implements PushService {

    /** appchat/send 端点 */
    static final String APPCHAT_SEND_URL = "https://qyapi.weixin.qq.com/cgi-bin/appchat/send";

    /** webhook 限速透传的企微错误码 */
    static final int ERR_CODE_WEBHOOK_LIMIT = 45009;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** bot 配置注册中心 */
    private final BotConfigRegistry botConfigRegistry;

    /** 鉴权 */
    private final ApiKeyGuard apiKeyGuard;

    /** token 管理（app 型） */
    private final AccessTokenManager accessTokenManager;

    /** webhook 出站限速 */
    private final WebhookRateLimiter webhookRateLimiter;

    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** 出站客户端 */
    private final RestClient restClient = buildClient();

    @Override
    public void push(PushRequest request, String apiKey) {
        PushChannel channel = parseChannel(request.channel());
        BotRuntimeConfig bot = botConfigRegistry.getBot(request.botKey())
                .orElseThrow(() -> new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + request.botKey()));
        apiKeyGuard.requireKey(bot, apiKey);

        if (channel == PushChannel.WEBHOOK) {
            pushWebhook(bot, request);
        } else {
            pushApp(bot, request);
        }
    }

    /** webhook 通道（不依赖 Redis：降级期可继续服务） */
    private void pushWebhook(BotRuntimeConfig bot, PushRequest request) {
        String url = bot.chatTargets().get(request.targetChat());
        if (url == null || url.isBlank()) {
            url = bot.webhookUrl();
        }
        if (url == null || url.isBlank()) {
            throw new RelayException(ErrorCode.BAD_REQUEST,
                    "botKey=" + bot.botKey() + " chatId=" + request.targetChat() + " 无 webhook 映射");
        }
        if (!webhookRateLimiter.tryAcquire(bot.botKey())) {
            metrics.count("relay_push_total", "channel", "webhook", "result", "limited");
            throw new RelayException(ErrorCode.WECOM_API_FAILED,
                    ERR_CODE_WEBHOOK_LIMIT + " webhook 20条/分钟限速（45009 透传）");
        }
        try {
            restClient.post()
                    .uri(url)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(webhookBody(request))
                    .retrieve()
                    .toBodilessEntity();
            metrics.count("relay_push_total", "channel", "webhook", "result", "ok");
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.PUSH.getCode())
                    .result("ok")
                    .botKey(bot.botKey())
                    .chatId(request.targetChat())
                    .context(Map.of("channel", PushChannel.WEBHOOK.getCode(),
                            "push_content", request.content()))
                    .build());
            // 内容归档·出·push 成功
            archiveRecorder.recordReply(bot, com.relaygate.archive.ArchiveCapturePoint.REPLY_PUSH,
                    "", "", request.targetChat(), "", request.msgType(), request.content());
        } catch (Exception e) {
            metrics.count("relay_push_total", "channel", "webhook", "result", "fail");
            throw new RelayException(ErrorCode.WECOM_API_FAILED, "webhook 推送失败", e);
        }
    }

    /** app 通道 */
    private void pushApp(BotRuntimeConfig bot, PushRequest request) {
        if (bot.type() != BotType.APP) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "botKey=" + bot.botKey() + " 非自建应用，不支持 app 通道");
        }
        if (request.targetChat() == null || request.targetChat().isBlank()) {
            // v1 仅群聊 appchat/send；单聊 message/send 列为后续
            throw new RelayException(ErrorCode.BAD_REQUEST, "app 通道 v1 仅群聊（targetChat 必填）");
        }
        String token = accessTokenManager.getToken(bot);
        try {
            String response = restClient.post()
                    .uri(APPCHAT_SEND_URL + "?access_token=" + token)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(appchatBody(request))
                    .retrieve()
                    .body(String.class);
            JsonNode node = MAPPER.readTree(response == null ? "{}" : response);
            int errcode = node.path("errcode").asInt(0);
            if (errcode != 0) {
                metrics.count("relay_push_total", "channel", "app", "result", "fail");
                throw new RelayException(ErrorCode.WECOM_API_FAILED,
                        "appchat/send errcode=" + errcode + " errmsg=" + node.path("errmsg").asText());
            }
            metrics.count("relay_push_total", "channel", "app", "result", "ok");
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.PUSH.getCode())
                    .result("ok")
                    .botKey(bot.botKey())
                    .chatId(request.targetChat())
                    .context(Map.of("channel", PushChannel.APP.getCode(),
                            "push_content", request.content()))
                    .build());
            // 内容归档·出·push 成功
            archiveRecorder.recordReply(bot, com.relaygate.archive.ArchiveCapturePoint.REPLY_PUSH,
                    "", "", request.targetChat(), "", request.msgType(), request.content());
        } catch (RelayException e) {
            throw e;
        } catch (org.springframework.web.client.RestClientResponseException e) {
            // 企微鉴权走 URL query（协议规定）：异常 message 含完整 URL（带 access_token），禁止原样入日志
            metrics.count("relay_push_total", "channel", "app", "result", "fail");
            throw new RelayException(ErrorCode.WECOM_API_FAILED,
                    "appchat/send HTTP " + e.getStatusCode().value(), e);
        } catch (Exception e) {
            metrics.count("relay_push_total", "channel", "app", "result", "fail");
            // 同上：只记异常类名，防 access_token 随 RestClient 异常 message 泄漏进日志/审计
            throw new RelayException(ErrorCode.WECOM_API_FAILED,
                    "appchat/send 出站失败: " + e.getClass().getSimpleName(), e);
        }
    }

    /** webhook 消息体（字段口径以最新文档复核，集中此一处） */
    private static String webhookBody(PushRequest request) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", request.msgType());
        Map<String, Object> inner = new HashMap<>();
        inner.put("content", request.content());
        inner.put("mentioned_list", new String[0]);
        body.put(request.msgType(), inner);
        return MAPPER.writeValueAsString(body);
    }

    /** appchat/send 消息体 */
    private static String appchatBody(PushRequest request) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("chatid", request.targetChat());
        body.put("msgtype", request.msgType());
        Map<String, Object> inner = new HashMap<>();
        inner.put("content", request.content());
        body.put(request.msgType(), inner);
        body.put("safe", 0);
        return MAPPER.writeValueAsString(body);
    }

    private static PushChannel parseChannel(String code) {
        try {
            return PushChannel.fromCode(code);
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, e.getMessage());
        }
    }

    private static RestClient buildClient() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) Duration.ofSeconds(3).toMillis());
        factory.setReadTimeout((int) Duration.ofSeconds(10).toMillis());
        return RestClient.builder().requestFactory(factory).build();
    }
}
