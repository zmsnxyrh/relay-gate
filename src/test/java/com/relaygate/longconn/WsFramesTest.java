package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 帧编解码单测：构造/解析对照官方文档示例（协议事实 2026-11-17）。
 */
class WsFramesTest {

    /** Jackson */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void parseAckFrame() {
        WsFrame frame = WsFrames.parse("{\"headers\":{\"req_id\":\"r-1\"},\"errcode\":0,\"errmsg\":\"ok\"}");
        assertTrue(frame.isAck());
        assertEquals("r-1", frame.reqId());
        assertEquals(0, frame.errcode());
        assertNull(frame.cmd());
    }

    @Test
    void parseMsgCallbackFrame() {
        String json = """
                {"cmd":"aibot_msg_callback","headers":{"req_id":"r-2"},
                 "body":{"msgid":"m-1","chatid":"oc_1","chattype":"group",
                   "from":{"userid":"u-1"},"msgtype":"text","text":{"content":"hi"}}}
                """;
        WsFrame frame = WsFrames.parse(json);
        assertFalse(frame.isAck());
        assertEquals("aibot_msg_callback", frame.cmd());
        assertEquals("r-2", frame.reqId());
        assertEquals("m-1", frame.body().path("msgid").asText());
        assertEquals("u-1", frame.body().path("from").path("userid").asText());
    }

    @Test
    void parseDisconnectedEventFrame() {
        String json = """
                {"cmd":"aibot_event_callback","headers":{"req_id":"r-3"},
                 "body":{"msgid":"m-2","msgtype":"event","event":{"eventtype":"disconnected_event"}}}
                """;
        WsFrame frame = WsFrames.parse(json);
        assertEquals(WsFrames.EVENT_DISCONNECTED, WsFrames.eventType(frame));
    }

    @Test
    void subscribeFrameMatchesOfficialShape() throws Exception {
        String json = WsFrames.subscribe("BOT-1", "SECRET-1", "r-4");
        JsonNode root = MAPPER.readTree(json);
        assertEquals("aibot_subscribe", root.path("cmd").asText());
        assertEquals("r-4", root.path("headers").path("req_id").asText());
        assertEquals("BOT-1", root.path("body").path("bot_id").asText());
        assertEquals("SECRET-1", root.path("body").path("secret").asText());
    }

    @Test
    void pingFrameShape() throws Exception {
        JsonNode root = MAPPER.readTree(WsFrames.ping("r-5"));
        assertEquals("ping", root.path("cmd").asText());
        assertEquals("r-5", root.path("headers").path("req_id").asText());
    }

    @Test
    void respondStreamFrameCarriesGivenContentAndFinish() throws Exception {
        // content 为全量替换（平台 2026-11-26 夜三实验二次定谳）——
        // 编码器只透传所给内容，本测试钉帧形：cmd/req_id/msgtype/stream.id/content/finish
        JsonNode root = MAPPER.readTree(WsFrames.respondStream("r-6", "stream-1", "全量内容", true));
        assertEquals("aibot_respond_msg", root.path("cmd").asText());
        assertEquals("r-6", root.path("headers").path("req_id").asText());
        assertEquals("stream", root.path("body").path("msgtype").asText());
        assertEquals("stream-1", root.path("body").path("stream").path("id").asText());
        assertEquals(true, root.path("body").path("stream").path("finish").asBoolean());
        assertEquals("全量内容", root.path("body").path("stream").path("content").asText());
    }

    @Test
    void respondTextAndWelcomeShape() throws Exception {
        assertEquals("aibot_respond_msg",
                MAPPER.readTree(WsFrames.respondText("r-7", "提示")).path("cmd").asText());
        JsonNode welcome = MAPPER.readTree(WsFrames.respondWelcome("r-8", "欢迎"));
        assertEquals("aibot_respond_welcome_msg", welcome.path("cmd").asText());
        assertEquals("欢迎", welcome.path("body").path("text").path("content").asText());
    }

    @Test
    void newReqIdIsUnique() {
        assertNotEquals(WsFrames.newReqId(), WsFrames.newReqId());
    }
}
