package com.relaygate.callback.normalize;

import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.TsSource;
import com.relaygate.core.model.UnifiedMessage;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 智能机器人归一化单测：字段映射（多候选容错）/单聊空 chatId/raw 恒存/流式事件识别。
 */
class SmartBotNormalizerTest {

    /** 被测 */
    private final SmartBotNormalizer normalizer = new SmartBotNormalizer();

    /** 测试 bot */
    private final BotRuntimeConfig bot = new BotRuntimeConfig("demo", BotType.SMART, "ww_corp", null,
            null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
            "http://wb", "key", java.util.Set.of("text"), true, null, Map.of(), Map.of(), true);

    @Test
    void normalizeMapsStandardFields() {
        String json = """
                {"msgid":"MSG-1","msgtype":"text","chatid":"oc_chat",
                 "from":{"userid":"u-1"},
                 "create_time":1700000000,
                 "text":{"content":"你好"},
                 "response_url":"https://open.weixin.qq.com/xxx"}
                """;
        UnifiedMessage m = normalizer.normalize(json, bot);
        assertEquals("demo", m.botKey());
        assertEquals(BotType.SMART, m.type());
        assertEquals("oc_chat", m.chatId());
        assertEquals("u-1", m.userId());
        assertEquals("text", m.msgType());
        assertEquals("你好", m.content());
        assertEquals("MSG-1", m.msgId());
        assertEquals("https://open.weixin.qq.com/xxx", m.responseUrl());
        assertEquals(1700000000L, m.ts());   // 企微侧创建时间作重排基准
        assertEquals(TsSource.WECOM, m.tsSource());   // create_time 提取且解析成功 → wecom
        assertEquals(json.strip(), m.raw().strip());
    }

    @Test
    void singleChatHasEmptyChatId() {
        String json = """
                {"msgid":"MSG-2","msgtype":"text","from_userid":"u-2",
                 "create_time":1700000001,"content":"单聊内容"}
                """;
        UnifiedMessage m = normalizer.normalize(json, bot);
        assertEquals("", m.chatId());
        assertEquals("u-2", m.userId());
        assertEquals("单聊内容", m.content());
    }

    @Test
    void missingCreateTimeFallsBackToNow() {
        String json = """
                {"msgid":"MSG-3","msgtype":"text","from_userid":"u-3","content":"x"}
                """;
        long before = System.currentTimeMillis() / 1000;
        UnifiedMessage m = normalizer.normalize(json, bot);
        assertTrue(Math.abs(m.ts() - before) <= 2, "缺创建时间取当前秒（文档注明重排尽力）");
        assertEquals(TsSource.RELAY_INGEST, m.tsSource(), "协议无时间字段 → ts=入站时刻自证 relay_ingest");
    }

    @Test
    void unparseableCreateTimeFallsBackToIngest() {
        // 第三态：候选存在但不可解析——ts 实为入站兜底，tsSource 须同判 relay_ingest（勿只判字段存在）
        String json = """
                {"msgid":"MSG-3b","msgtype":"text","from_userid":"u-3b","create_time":"abc","content":"x"}
                """;
        long before = System.currentTimeMillis() / 1000;
        UnifiedMessage m = normalizer.normalize(json, bot);
        assertTrue(Math.abs(m.ts() - before) <= 2, "不可解析取当前秒兜底");
        assertEquals(TsSource.RELAY_INGEST, m.tsSource(), "存在但不可解析同 relay_ingest");
    }

    @Test
    void streamPullEventDetected() {
        String pull = """
                {"msgtype":"stream","stream":{"id":"mid-abc"},"event_type":"refresh"}
                """;
        assertTrue(normalizer.isStreamPullEvent(pull));
        assertEquals("mid-abc", normalizer.streamPullId(pull));
    }

    @Test
    void textMessageIsNotStreamPull() {
        String msg = """
                {"msgid":"MSG-4","msgtype":"text","from_userid":"u","content":"hi"}
                """;
        assertFalse(normalizer.isStreamPullEvent(msg));
    }

    @Test
    void alternateFieldNamesTolerated() {
        // 待核实字段的容错：msg_type / chat_id / createTime 等候选
        String json = """
                {"msg_id":"MSG-5","msg_type":"markdown","chat_id":"oc_x","from":"u-9",
                 "createTime":"1700000002","markdown":{"content":"# 标题"}}
                """;
        UnifiedMessage m = normalizer.normalize(json, bot);
        assertEquals("markdown", m.msgType());
        assertEquals("oc_x", m.chatId());
        assertEquals("u-9", m.userId());
        assertEquals("# 标题", m.content());
        assertEquals(1700000002L, m.ts());
        assertEquals(TsSource.WECOM, m.tsSource(), "createTime 字符串候选解析成功 → wecom（多候选生效）");
    }
}
