package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * 长连接帧编解码。
 *
 * <p>命令码值：aibot_subscribe（订阅）/ ping（心跳）/ aibot_respond_msg（回复消息）/
 * aibot_respond_welcome_msg（欢迎语）/ aibot_msg_callback（消息回调）/ aibot_event_callback（事件回调）。</p>
 */
public final class WsFrames {

    /** 订阅命令 */
    public static final String CMD_SUBSCRIBE = "aibot_subscribe";

    /** 心跳命令 */
    public static final String CMD_PING = "ping";

    /** 回复消息命令 */
    public static final String CMD_RESPOND = "aibot_respond_msg";

    /** 回复欢迎语命令 */
    public static final String CMD_RESPOND_WELCOME = "aibot_respond_welcome_msg";

    /** 消息回调命令 */
    public static final String CMD_MSG_CALLBACK = "aibot_msg_callback";

    /** 事件回调命令 */
    public static final String CMD_EVENT_CALLBACK = "aibot_event_callback";

    /** 连接断开事件类型（新连接踢旧连时旧侧收到） */
    public static final String EVENT_DISCONNECTED = "disconnected_event";

    /** 进入会话事件类型（欢迎语 5s 窗口） */
    public static final String EVENT_ENTER_CHAT = "enter_chat";

    /** 平台 ack 错误码：不合法的消息类型（dev 实测 2026-11-25） */
    public static final int ERRCODE_ILLEGAL_MSGTYPE = 40008;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WsFrames() {
    }

    /** 生成请求 req_id（与 messageId 同风格） */
    public static String newReqId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    /** 解析入站帧（非法 JSON 抛 BAD_REQUEST） */
    public static WsFrame parse(String json) {
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "长连接帧 JSON 解析失败", e);
        }
        return new WsFrame(
                textOrNull(root.path("cmd")),
                textOrNull(root.path("headers").path("req_id")),
                root.path("body").isMissingNode() ? null : root.path("body"),
                root.hasNonNull("errcode") ? root.path("errcode").asInt() : null,
                textOrNull(root.path("errmsg")));
    }

    /** 订阅请求（BotID + 长连接专用 Secret；有频率保护，勿反复发送） */
    public static String subscribe(String botId, String secret, String reqId) {
        Map<String, Object> body = new HashMap<>();
        body.put("bot_id", botId);
        body.put("secret", secret);
        return request(CMD_SUBSCRIBE, reqId, body);
    }

    /** 心跳请求 */
    public static String ping(String reqId) {
        return request(CMD_PING, reqId, null);
    }

    /** 回复文本消息（req_id 透传回调；仅支持流式回复的智能机器人拒收——errcode
     *  {@link #ERRCODE_ILLEGAL_MSGTYPE}，send 路径对这类 bot 改发 {@link #respondStream} 终帧（一次
     *  送达全文定稿气泡；气泡已有部分内容时 text 兜底走本帧）） */
    public static String respondText(String reqId, String content) {
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", "text");
        body.put("text", Map.of("content", content));
        return request(CMD_RESPOND, reqId, body);
    }

    /** 回复流式消息（stream.id 关联：首帧创建/同 id 刷新/finish 收尾）。content 为**全量替换**——
     *  平台 2026-11-26 夜三实验二次定谳（E5/E5b/E5c）：每拍 content 替换气泡全文，
     *  空串 finish 会清空气泡（与腾讯云接入指南一致；11-25「增量追加」定谳作废——当日实测与今日
     *  行为矛盾，疑似平台两日间变更行为，以二次定谳为准）：每拍传累积全量、finish 拍传全量定稿
     *  （严禁空串）。stream.id 须复用入站首帧的流 id（=messageId）——新建 id 会在群里多出一条孤立消息 */
    public static String respondStream(String reqId, String streamId, String content, boolean finish) {
        Map<String, Object> stream = new HashMap<>();
        stream.put("id", streamId);
        stream.put("finish", finish);
        stream.put("content", content == null ? "" : content);
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", "stream");
        body.put("stream", stream);
        return request(CMD_RESPOND, reqId, body);
    }

    /** 回复欢迎语（enter_chat 事件 5s 窗口内） */
    public static String respondWelcome(String reqId, String content) {
        Map<String, Object> body = new HashMap<>();
        body.put("msgtype", "text");
        body.put("text", Map.of("content", content));
        return request(CMD_RESPOND_WELCOME, reqId, body);
    }

    /** 事件回调帧的 eventtype（无则空串） */
    public static String eventType(WsFrame frame) {
        if (frame.body() == null) {
            return "";
        }
        String type = textOrNull(frame.body().path("event").path("eventtype"));
        return type == null ? "" : type;
    }

    /** 构造请求帧 JSON */
    private static String request(String cmd, String reqId, Map<String, Object> body) {
        Map<String, Object> frame = new HashMap<>();
        frame.put("cmd", cmd);
        frame.put("headers", Map.of("req_id", reqId == null ? newReqId() : reqId));
        if (body != null) {
            frame.put("body", body);
        }
        try {
            return MAPPER.writeValueAsString(frame);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.INTERNAL_ERROR, "长连接帧序列化失败: " + cmd, e);
        }
    }

    private static String textOrNull(JsonNode node) {
        String v = node.asText("");
        return v.isEmpty() ? null : v;
    }
}
