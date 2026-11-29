package com.relaygate.callback;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.crypto.SmartBotCrypt;
import com.relaygate.callback.crypto.WxCryptFactory;
import com.relaygate.callback.normalize.SmartBotNormalizer;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.core.pipeline.IngestOutcome;
import com.relaygate.core.pipeline.IngestPipeline;
import com.relaygate.stream.StreamSessionManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

/**
 * 智能机器人回调（URL 回调）：GET echostr 验证（1s 内应答明文）、
 * POST 消息/事件（5s 内 ACK）。事件分流：消息→管道；流式拉取→控制面直接应答；
 * 撤回/编辑等→静默忽略+审计。ACK 口径：流式 bot 回 stream 占位、非流式空应答、
 * 超长/限流回提示、去重/类型过滤静默。
 */
@Slf4j
@RestController
@RequiredArgsConstructor
public class BotCallbackController {

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** bot 配置注册中心 */
    private final BotConfigRegistry botConfigRegistry;

    /** crypto 工厂 */
    private final WxCryptFactory cryptFactory;

    /** 归一化 */
    private final SmartBotNormalizer normalizer;

    /** 入站管道 */
    private final IngestPipeline pipeline;

    /** 流式会话管理 */
    private final StreamSessionManager streamSessionManager;

    /** 降级状态机 */
    private final com.relaygate.wal.DegradedState degradedState;

    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 提示文案 */
    private final PromptTemplates promptTemplates;

    /** 审计 */
    private final AuditLogger auditLogger;

    /**
     * URL 验证：验签+解密 echostr，明文返回（1s 内）。
     */
    @GetMapping(value = "/callback/{botKey}", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> verifyUrl(@PathVariable String botKey,
                                            @RequestParam("msg_signature") String msgSignature,
                                            @RequestParam("timestamp") String timestamp,
                                            @RequestParam("nonce") String nonce,
                                            @RequestParam("echostr") String echostr) {
        // P3：入口守卫在 try 外抛 BOT_NOT_FOUND 会裸 500——callback 包有意
        // 不走全局 advice（企微只看状态码），须就地消化：BOT_NOT_FOUND→404 空体（对齐 mapCallbackError）
        BotRuntimeConfig bot;
        try {
            bot = requireSmartBot(botKey);
        } catch (RelayException e) {
            log.warn("智能机器人 echostr 验证 bot 解析失败 botKey={}: {}", botKey, e.getMessage());
            return mapCallbackError(e);
        }
        try {
            String plain = cryptFactory.smartCrypt(bot).verifyEchostr(msgSignature, timestamp, nonce, echostr);
            return ResponseEntity.ok(plain);
        } catch (RelayException e) {
            log.warn("echostr 验证失败 botKey={}: {}", botKey, e.getMessage());
            return ResponseEntity.status(403).build();
        }
    }

    /**
     * 消息/事件回调：验签解密 → 分流 → 毫秒级 ACK。
     */
    @PostMapping(value = "/callback/{botKey}")
    public ResponseEntity<String> onMessage(@PathVariable String botKey,
                                            @RequestParam("timestamp") String timestamp,
                                            @RequestParam("nonce") String nonce,
                                            @RequestParam(value = "msg_signature", required = false) String urlSignature,
                                            @RequestBody String body) {
        try {
            // 入口守卫移入 try：未知 bot 的 BOT_NOT_FOUND 经 mapCallbackError 转 404（P3，防裸 500）
            BotRuntimeConfig bot = requireSmartBot(botKey);
            SmartBotCrypt crypt = cryptFactory.smartCrypt(bot);
            String encrypt = extractEncrypt(body);
            String signature = extractSignature(body, urlSignature);
            String plain = crypt.decryptCallback(encrypt, signature, timestamp, nonce);

            // 事件分流：流式拉取 → 控制面直接应答
            if (normalizer.isStreamPullEvent(plain)) {
                return streamPullReply(bot, crypt, plain, timestamp, nonce);
            }
            // 非消息事件（撤回/编辑等）→ 默认白名单外，静默忽略+审计留痕
            if (!isMessageEvent(plain)) {
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.IGNORED_EVENT.getCode())
                        .result("smart")
                        .botKey(botKey)
                        .context(Map.of("msg_type", normalizerField(plain)))
                        .build());
                return ResponseEntity.ok("");
            }
            // 消息事件 → 管道（流式 bot 预分配 messageId 并前置建会话：XADD 对消费者可见即可能
            // 被投递→append，create 晚于 XADD 撞 SESSION_NOT_FOUND——v2.8 WAIT 300ms 放大至必现，
            // v2.9.1 修复；拦截时孤儿空会话由空闲 finish + TTL 自清）
            UnifiedMessage message = normalizer.normalize(plain, bot);
            String preassignedMessageId = null;
            if (bot.streaming() && degradedState.isRedisHealthy()) {
                preassignedMessageId = java.util.UUID.randomUUID().toString().replace("-", "");
                streamSessionManager.create(preassignedMessageId);
            }
            IngestOutcome outcome = pipeline.process(message, preassignedMessageId);
            return replyFor(bot, crypt, outcome, message, timestamp, nonce);
        } catch (RelayException e) {
            return mapCallbackError(e);
        }
    }

    /** 流式拉取应答：读会话状态回增量；无会话按 finish=true+繁忙文案兜底 */
    private ResponseEntity<String> streamPullReply(BotRuntimeConfig bot, SmartBotCrypt crypt,
                                                   String plain, String timestamp, String nonce) {
        String streamId = normalizer.streamPullId(plain);
        StreamSessionManager.PullResult pull = streamSessionManager.pull(streamId);
        Map<String, Object> stream = new HashMap<>();
        stream.put("id", streamId);
        stream.put("finish", pull.finish());
        stream.put("delta", pull.delta());
        if (!pull.exists()) {
            // 会话不存在（降级期/超时）：finish=true + 繁忙文案（气泡不悬挂）
            String busy = promptTemplates.resolve(bot.prompts(),
                    com.relaygate.common.prompt.PromptKey.BUSY);
            stream.put("delta", busy);
            // 内容归档·出·系统提示
            archiveRecorder.recordSystemPrompt(bot, "", "", busy);
        }
        Map<String, Object> inner = new HashMap<>();
        inner.put("code", 0);
        inner.put("stream", stream);
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.STREAM_PULL.getCode())
                .result("ok")
                .botKey(bot.botKey())
                .messageId(streamId)
                .context(Map.of("finish", String.valueOf(pull.finish())))
                .build());
        return ResponseEntity.ok(crypt.encryptReply(toJson(inner), timestamp, nonce));
    }

    /** 按管道结果构造 ACK 应答 */
    private ResponseEntity<String> replyFor(BotRuntimeConfig bot, SmartBotCrypt crypt,
                                            IngestOutcome outcome, com.relaygate.core.model.UnifiedMessage message,
                                            String timestamp, String nonce) {
        if (!outcome.accepted()) {
            if (outcome.prompt() == null) {
                return ResponseEntity.ok("");   // 去重/类型过滤/防重放：静默
            }
            // 超长/限流：回提示消息
            // 内容归档·出·系统提示
            archiveRecorder.recordSystemPrompt(bot, message.chatId(), message.userId(), outcome.prompt());
            return ResponseEntity.ok(crypt.encryptReply(
                    textReply(outcome.prompt()), timestamp, nonce));
        }
        if (bot.streaming()) {
            // 流式占位：id=投递ID，finish=false → 群里出现「正在输入」气泡
            // （会话已在 process 前建好——防 append/拉取先于 create，v2.9.1 竞态修复）
            return ResponseEntity.ok(crypt.encryptReply(
                    streamPlaceholder(outcome.messageId()), timestamp, nonce));
        }
        return ResponseEntity.ok("");   // 非流式：空 ACK
    }

    /** 回调异常 → HTTP 口径（不 ACK 触发企微重试的只有 5xx） */
    private ResponseEntity<String> mapCallbackError(RelayException e) {
        return switch (e.getErrorCode()) {
            case WAL_WRITE_FAILED, INTERNAL_ERROR, XADD_FAILED, DELIVER_FAILED ->
                    ResponseEntity.status(500).build();
            case BOT_NOT_FOUND -> ResponseEntity.status(404).build();
            default -> ResponseEntity.status(403).build();   // 验签/解密/参数类
        };
    }

    private BotRuntimeConfig requireSmartBot(String botKey) {
        BotRuntimeConfig bot = botConfigRegistry.getBot(botKey)
                .orElseThrow(() -> new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + botKey));
        if (bot.type() != BotType.SMART) {
            throw new RelayException(ErrorCode.BAD_REQUEST,
                    "botKey=" + botKey + " 协议为 " + bot.type() + "，智能机器人回调仅受理 SMART");
        }
        if (!bot.enabled()) {
            throw new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + botKey + " 已禁用");
        }
        return bot;
    }

    /** 提取回调体 encrypt 字段 */
    private static String extractEncrypt(String body) {
        try {
            JsonNode node = MAPPER.readTree(body);
            String encrypt = firstNonBlank(node, "encrypt", "Encrypt");
            if (encrypt == null) {
                throw new RelayException(ErrorCode.BAD_REQUEST, "回调体缺 encrypt");
            }
            return encrypt;
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "回调体非 JSON", e);
        }
    }

    /** 签名取 body 内 msgsignature，缺失回落 URL 参数 msg_signature */
    private static String extractSignature(String body, String urlSignature) {
        try {
            JsonNode node = MAPPER.readTree(body);
            String sig = firstNonBlank(node, "msgsignature", "msg_signature", "msgSignature");
            return sig != null ? sig : urlSignature;
        } catch (Exception e) {
            return urlSignature;
        }
    }

    /** 是否消息事件（有 msgtype 且非 stream/event 类） */
    private static boolean isMessageEvent(String plain) {
        try {
            JsonNode node = MAPPER.readTree(plain);
            String msgType = firstNonBlank(node, "msgtype", "msg_type");
            if (msgType == null) {
                return false;
            }
            return !"stream".equalsIgnoreCase(msgType) && !"event".equalsIgnoreCase(msgType);
        } catch (Exception e) {
            return false;
        }
    }

    private static String normalizerField(String plain) {
        try {
            JsonNode node = MAPPER.readTree(plain);
            String t = firstNonBlank(node, "msgtype", "msg_type");
            return t == null ? "unknown" : t;
        } catch (Exception e) {
            return "unparsable";
        }
    }

    private static String firstNonBlank(JsonNode node, String... fields) {
        for (String f : fields) {
            JsonNode v = node.get(f);
            if (v != null && !v.isNull() && !v.asText().isBlank()) {
                return v.asText();
            }
        }
        return null;
    }

    /** 文本提示回复体（字段口径待核实项，集中此两处） */
    private static String textReply(String prompt) {
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", "text");
        body.put("text", Map.of("content", prompt));
        return toJson(body);
    }

    /** 流式占位回复体 */
    private static String streamPlaceholder(String messageId) {
        Map<String, Object> body = new HashMap<>();
        body.put("stream", Map.of("id", messageId, "finish", false));
        return toJson(body);
    }

    /** JSON 序列化（受检异常转类型化） */
    private static String toJson(Object body) {
        try {
            return MAPPER.writeValueAsString(body);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.INTERNAL_ERROR, "回复体序列化失败", e);
        }
    }
}
