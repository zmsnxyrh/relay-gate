package com.relaygate.callback.normalize;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.TsSource;
import com.relaygate.core.model.UnifiedMessage;
import org.springframework.stereotype.Component;

/**
 * 智能机器人（JSON）归一化：协议字段 → UnifiedMessage。
 *
 * <p>字段口径：msgid / msgtype / chatid（单聊缺失）/ from（用户）/ create_time（重排基准 ts）/
 * text.content / response_url。创建时间字段缺失/不可解析时取当前秒且 tsSource=relay_ingest
 * （实抓包定谳该协议无时间字段）。</p>
 */
@Component
public class SmartBotNormalizer {

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * 归一化明文回调 JSON。
     *
     * @param plainJson 解密后的回调明文
     * @param bot       所属 bot
     * @return 统一消息（messageId/seq 由管道与投递侧回填）
     * @throws RelayException BAD_REQUEST：JSON 解析失败/缺关键字段
     */
    public UnifiedMessage normalize(String plainJson, BotRuntimeConfig bot) {
        JsonNode root = parse(plainJson);
        String msgType = firstText(root, "msgtype", "msg_type", "MsgType");
        if (msgType == null || msgType.isBlank()) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "智能机器人回调缺 msgtype");
        }
        // ts 与 tsSource 同源判定：创建时间候选「提取且解析成功」→ wecom；落空/不可解析走入站时刻兜底 → relay_ingest
        Long createTime = extractCreateTime(root);
        boolean fromWecom = createTime != null;
        long ts = fromWecom ? createTime : System.currentTimeMillis() / 1000;
        return new UnifiedMessage(
                bot.botKey(),
                BotType.SMART,
                bot.corpId(),
                textOrNull(root, "chatid", "chat_id", "ChatId") == null ? "" : textOrNull(root, "chatid", "chat_id", "ChatId"),
                requireSender(root),
                msgType,
                extractContent(root, msgType),
                firstText(root, "msgid", "msg_id", "MsgId"),
                null,
                null,
                textOrNull(root, "response_url", "responseUrl"),
                null,
                plainJson,
                ts,
                fromWecom ? TsSource.WECOM : TsSource.RELAY_INGEST);
    }

    /**
     * 是否流式刷新事件（msgtype=stream 且携带 stream.id：控制面直接应答）。
     *
     * @param plainJson 回调明文
     * @return true = 流式拉取事件
     */
    public boolean isStreamPullEvent(String plainJson) {
        JsonNode root = parse(plainJson);
        return "stream".equalsIgnoreCase(firstText(root, "msgtype", "msg_type"))
                && root.path("stream").path("id").asText("").length() > 0;
    }

    /**
     * 提取流式拉取事件的 stream id（= relay 投递 messageId）。
     */
    public String streamPullId(String plainJson) {
        return parse(plainJson).path("stream").path("id").asText("");
    }

    /** 解析 JSON（复用容错） */
    private static JsonNode parse(String plainJson) {
        try {
            return MAPPER.readTree(plainJson);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "智能机器人回调 JSON 解析失败", e);
        }
    }

    /** 发送者字段（多候选） */
    private static String requireSender(JsonNode root) {
        JsonNode from = root.path("from");
        if (from.isObject() && from.path("userid").asText("").length() > 0) {
            return from.path("userid").asText();
        }
        String userId = firstText(root, "from_userid", "from", "userid", "UserId", "FromUserName");
        return userId == null ? "" : userId;
    }

    /** 内容字段（按消息类型取 text/markdown/content 等内层） */
    private static String extractContent(JsonNode root, String msgType) {
        JsonNode typed = root.path(msgType);
        if (typed.isObject() && typed.path("content").asText("").length() > 0) {
            return typed.path("content").asText();
        }
        return firstText(root, "content", "Content");
    }

    /**
     * 提取协议创建时间（秒；多候选字段名逐个尝试，未来企微若加时间字段 ts 与 tsSource 自动同翻）。
     * 协议字段不可用（候选全落空 / 存在但不可解析）返回 null，由调用方同源判定兜底入站时刻。
     */
    private static Long extractCreateTime(JsonNode root) {
        JsonNode node = firstNode(root, "create_time", "CreateTime", "createTime");
        if (node == null) {
            return null;
        }
        if (node.canConvertToLong()) {
            return node.asLong();
        }
        try {
            return Long.parseLong(node.asText().trim());
        } catch (NumberFormatException ignored) {
            // 候选存在但不可解析：落入兜底（tsSource 同判 relay_ingest，勿只判字段存在）
            return null;
        }
    }

    private static String firstText(JsonNode root, String... fields) {
        for (String field : fields) {
            JsonNode node = root.get(field);
            if (node != null && !node.isNull() && node.asText().length() > 0) {
                return node.asText();
            }
        }
        return null;
    }

    private static JsonNode firstNode(JsonNode root, String... fields) {
        for (String field : fields) {
            JsonNode node = root.get(field);
            if (node != null && !node.isNull()) {
                return node;
            }
        }
        return null;
    }

    private static String textOrNull(JsonNode root, String... fields) {
        String v = firstText(root, fields);
        return v == null ? null : v;
    }
}
