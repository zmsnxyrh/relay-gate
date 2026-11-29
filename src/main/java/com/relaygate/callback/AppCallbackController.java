package com.relaygate.callback;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.crypto.AppXmlCrypt;
import com.relaygate.callback.crypto.WxCryptFactory;
import com.relaygate.callback.normalize.AppXmlNormalizer;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.core.pipeline.IngestOutcome;
import com.relaygate.core.pipeline.IngestPipeline;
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

import java.util.Map;

/**
 * 自建应用回调：GET echostr 验证、POST 消息。
 * ACK 口径：非流式空应答；超长/限流回加密 XML 被动提示；去重/类型过滤静默；
 * 自建应用回复链路走 push（appchat/webhook），无 response_url。
 */
@Slf4j
@RestController
@RequiredArgsConstructor
public class AppCallbackController {

    /** bot 配置注册中心 */
    private final BotConfigRegistry botConfigRegistry;

    /** crypto 工厂 */
    private final WxCryptFactory cryptFactory;

    /** 归一化 */
    private final AppXmlNormalizer normalizer;

    /** 入站管道 */
    private final IngestPipeline pipeline;

    /** 审计 */
    private final AuditLogger auditLogger;

    /**
     * URL 验证：验签+解密 echostr，明文返回。
     */
    @GetMapping(value = "/callback/app/{botKey}", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> verifyUrl(@PathVariable String botKey,
                                            @RequestParam("msg_signature") String msgSignature,
                                            @RequestParam("timestamp") String timestamp,
                                            @RequestParam("nonce") String nonce,
                                            @RequestParam("echostr") String echostr) {
        // P3同型：入口守卫就地消化，BOT_NOT_FOUND→404 空体，防裸 500
        BotRuntimeConfig bot;
        try {
            bot = requireAppBot(botKey);
        } catch (RelayException e) {
            log.warn("自建应用 echostr 验证 bot 解析失败 botKey={}: {}", botKey, e.getMessage());
            return mapCallbackError(e);
        }
        try {
            String plain = cryptFactory.appCrypt(bot).verifyEchostr(msgSignature, timestamp, nonce, echostr);
            return ResponseEntity.ok(plain);
        } catch (RelayException e) {
            log.warn("自建应用 echostr 验证失败 botKey={}: {}", botKey, e.getMessage());
            return ResponseEntity.status(403).build();
        }
    }

    /**
     * 消息回调：验签解密 → 归一化 → 管道 → ACK。
     */
    @PostMapping(value = "/callback/app/{botKey}")
    public ResponseEntity<String> onMessage(@PathVariable String botKey,
                                            @RequestParam("msg_signature") String msgSignature,
                                            @RequestParam("timestamp") String timestamp,
                                            @RequestParam("nonce") String nonce,
                                            @RequestBody String body) {
        try {
            // 入口守卫移入 try：未知 bot 的 BOT_NOT_FOUND 经 mapCallbackError 转 404（P3，防裸 500）
            BotRuntimeConfig bot = requireAppBot(botKey);
            AppXmlCrypt crypt = cryptFactory.appCrypt(bot);
            String plainXml = crypt.decryptCallbackXml(body, msgSignature, timestamp, nonce);
            UnifiedMessage message = normalizer.normalize(plainXml, bot);
            IngestOutcome outcome = pipeline.process(message);
            if (!outcome.accepted() && outcome.prompt() != null) {
                // 超长/限流：加密 XML 被动提示（完整回文结构，字段口径待真实联调核实）
                String replyXml = passiveTextReply(bot, message, outcome.prompt());
                return ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .body(crypt.encryptReplyXml(replyXml, timestamp, nonce));
            }
            // 空应答（无被动回复）；静默拦截同样空应答
            return ResponseEntity.ok("");
        } catch (RelayException e) {
            return mapCallbackError(e);
        }
    }

    /** 被动回复明文 XML（自建应用协议：ToUserName=发送用户/FromUserName=CorpID/CreateTime/MsgType/Content） */
    private static String passiveTextReply(BotRuntimeConfig bot, UnifiedMessage message, String prompt) {
        return "<xml>"
                + "<ToUserName><![CDATA[" + orEmpty(message.userId()) + "]]></ToUserName>"
                + "<FromUserName><![CDATA[" + orEmpty(bot.corpId()) + "]]></FromUserName>"
                + "<CreateTime>" + System.currentTimeMillis() / 1000 + "</CreateTime>"
                + "<MsgType><![CDATA[text]]></MsgType>"
                + "<Content><![CDATA[" + escapeCdata(prompt) + "]]></Content>"
                + "</xml>";
    }

    /** CDATA 转义（文案含 ]]> 时拆分闭合，防 XML 结构破坏） */
    private static String escapeCdata(String s) {
        return s.replace("]]>", "]]]]><![CDATA[>");
    }

    private static String orEmpty(String s) {
        return s == null ? "" : s;
    }

    /** 回调异常 → HTTP 口径（5xx 不 ACK 触发企微重试） */
    private ResponseEntity<String> mapCallbackError(RelayException e) {
        if (!isIgnorableEvent(e)) {
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.IGNORED_EVENT.getCode())
                    .result("app")
                    .botKey("unknown")
                    .context(Map.of("error", String.valueOf(e.getMessage())))
                    .build());
        }
        return switch (e.getErrorCode()) {
            case WAL_WRITE_FAILED, INTERNAL_ERROR, XADD_FAILED, DELIVER_FAILED ->
                    ResponseEntity.status(500).build();
            case BOT_NOT_FOUND -> ResponseEntity.status(404).build();
            default -> ResponseEntity.status(403).build();
        };
    }

    private boolean isIgnorableEvent(RelayException e) {
        return e.getErrorCode() != ErrorCode.BAD_REQUEST;
    }

    private BotRuntimeConfig requireAppBot(String botKey) {
        BotRuntimeConfig bot = botConfigRegistry.getBot(botKey)
                .orElseThrow(() -> new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + botKey));
        if (bot.type() != BotType.APP) {
            throw new RelayException(ErrorCode.BAD_REQUEST,
                    "botKey=" + botKey + " 协议为 " + bot.type() + "，自建应用回调仅受理 APP");
        }
        if (!bot.enabled()) {
            throw new RelayException(ErrorCode.BOT_NOT_FOUND, "botKey=" + botKey + " 已禁用");
        }
        return bot;
    }
}
