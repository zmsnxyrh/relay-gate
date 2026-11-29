package com.relaygate.sender;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.wal.DegradedState;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;

/**
 * agent 侧 API（内网入口 + per-bot API key）：
 * 流式 append / 一次性 send / 主动 push。
 */
@Slf4j
@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class RelayApiController {

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 流式会话管理 */
    private final StreamSessionManager streamSessionManager;

    /** send 服务 */
    private final SendService sendService;

    /** push 服务 */
    private final PushService pushService;

    /** bot 配置注册中心（append 鉴权反查） */
    private final BotConfigRegistry botConfigRegistry;

    /** Redis 操作模板（append 鉴权反查 messageId 索引） */
    private final StringRedisTemplate redisTemplate;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 鉴权 */
    private final ApiKeyGuard apiKeyGuard;

    /** 审计 */
    private final AuditLogger auditLogger;

    /**
     * 流式追加。
     */
    @PostMapping("/stream/{messageId}/append")
    public ResponseEntity<Map<String, Object>> append(@PathVariable String messageId,
                                                      @Valid @RequestBody AppendRequest request,
                                                      @RequestHeader(value = ApiKeyGuard.HEADER, required = false) String apiKey) {
        requireAppendAuth(messageId, apiKey);
        streamSessionManager.append(messageId,
                request.content() == null ? "" : request.content(),
                Boolean.TRUE.equals(request.finish()));
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.STREAM_APPEND.getCode())
                .result("ok")
                .messageId(messageId)
                .context(Map.of("finish", String.valueOf(request.finish()),
                        "deltaLen", String.valueOf(request.content() == null ? 0 : request.content().length())))
                .build());
        return ResponseEntity.ok(Map.of("ok", true));
    }

    /**
     * 一次性回复。
     */
    @PostMapping("/send")
    public ResponseEntity<Map<String, Object>> send(@Valid @RequestBody SendRequest request,
                                                    @RequestHeader(value = ApiKeyGuard.HEADER, required = false) String apiKey,
                                                    @RequestHeader(value = "X-Relay-Forward", required = false) String forwarded) {
        sendService.send(request, apiKey, "1".equals(forwarded));
        return ResponseEntity.ok(Map.of("ok", true));
    }

    /**
     * 主动推送（webhook / app）。
     */
    @PostMapping("/push")
    public ResponseEntity<Map<String, Object>> push(@Valid @RequestBody PushRequest request,
                                                    @RequestHeader(value = ApiKeyGuard.HEADER, required = false) String apiKey) {
        pushService.push(request, apiKey);
        return ResponseEntity.ok(Map.of("ok", true));
    }

    /** append 鉴权：messageId 索引反查 botKey；索引缺失（重放迟到/TTL 过）回落全量 key 匹配 */
    private void requireAppendAuth(String messageId, String apiKey) {
        if (apiKey == null || apiKey.isBlank()) {
            throw new RelayException(ErrorCode.UNAUTHORIZED, "API key 缺失");
        }
        String resolvedBotKey = null;
        if (degradedState.isRedisHealthy()) {
            try {
                String value = redisTemplate.opsForValue().get(RedisKeys.messageId(messageId));
                if (value != null) {
                    resolvedBotKey = MAPPER.readTree(value).path("botKey").asText(null);
                }
            } catch (Exception e) {
                log.debug("append 鉴权索引反查失败 messageId={}: {}", messageId, e.getMessage());
            }
        }
        if (resolvedBotKey != null && !resolvedBotKey.isBlank()) {
            BotRuntimeConfig bot = botConfigRegistry.getBot(resolvedBotKey).orElse(null);
            if (bot == null) {
                throw new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + resolvedBotKey);
            }
            apiKeyGuard.requireKey(bot, apiKey);
            return;
        }
        // 索引缺失回落：按 key 反查 bot（key 为 per-bot 密钥，仅一个 bot 持有；
        // 常量时间比较与 ApiKeyGuard 同口径，防时序侧信道）
        for (var bot : botConfigRegistry.enabledBots()) {
            if (bot.agentApiKey() != null && MessageDigest.isEqual(
                    bot.agentApiKey().getBytes(StandardCharsets.UTF_8),
                    apiKey.getBytes(StandardCharsets.UTF_8))) {
                return;
            }
        }
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.AUTH_FAIL.getCode())
                .result("append")
                .messageId(messageId)
                .build());
        throw new RelayException(ErrorCode.UNAUTHORIZED, "append 鉴权失败");
    }
}
