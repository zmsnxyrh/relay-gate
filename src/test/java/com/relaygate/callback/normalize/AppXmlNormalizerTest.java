package com.relaygate.callback.normalize;

import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.TsSource;
import com.relaygate.core.model.UnifiedMessage;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 自建应用 XML 归一化单测：标准企微字段映射/群聊 ChatId/无 response_url。
 */
class AppXmlNormalizerTest {

    /** 被测 */
    private final AppXmlNormalizer normalizer = new AppXmlNormalizer();

    /** 测试 bot */
    private final BotRuntimeConfig bot = new BotRuntimeConfig("appbot", BotType.APP, "ww_corp", "1000002",
            "secret", "token", "aes", com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
            "http://wb", "key", java.util.Set.of("text"), false, null, Map.of(), Map.of(), true);

    @Test
    void normalizeMapsStandardXml() {
        String xml = """
                <xml>
                   <ToUserName><![CDATA[ww_corp]]></ToUserName>
                   <FromUserName><![CDATA[u-1]]></FromUserName>
                   <CreateTime>1700000000</CreateTime>
                   <MsgType><![CDATA[text]]></MsgType>
                   <Content><![CDATA[你好]]></Content>
                   <MsgId>789</MsgId>
                   <AgentID>1000002</AgentID>
                </xml>
                """;
        UnifiedMessage m = normalizer.normalize(xml, bot);
        assertEquals("appbot", m.botKey());
        assertEquals(BotType.APP, m.type());
        assertEquals("ww_corp", m.corpId());
        assertEquals("", m.chatId());   // 非群聊回调无 ChatId
        assertEquals("u-1", m.userId());
        assertEquals("text", m.msgType());
        assertEquals("你好", m.content());
        assertEquals("789", m.msgId());
        assertEquals(1700000000L, m.ts());
        assertEquals(TsSource.WECOM, m.tsSource());   // CreateTime 提取且解析成功 → wecom
        assertNull(m.responseUrl());   // 自建应用无 response_url（回复走 push）
    }

    @Test
    void missingCreateTimeFallsBackToIngest() {
        // 防御路径：CreateTime 缺失 → ts=入站时刻，tsSource=relay_ingest（与 ts 兜底同一判定）
        String xml = """
                <xml>
                   <ToUserName><![CDATA[ww_corp]]></ToUserName>
                   <FromUserName><![CDATA[u-3]]></FromUserName>
                   <MsgType><![CDATA[text]]></MsgType>
                   <Content><![CDATA[x]]></Content>
                   <MsgId>791</MsgId>
                </xml>
                """;
        long before = System.currentTimeMillis() / 1000;
        UnifiedMessage m = normalizer.normalize(xml, bot);
        assertTrue(Math.abs(m.ts() - before) <= 2, "缺 CreateTime 取当前秒兜底");
        assertEquals(TsSource.RELAY_INGEST, m.tsSource());
    }

    @Test
    void unparseableCreateTimeFallsBackToIngest() {
        // 第三态：CreateTime 存在但不可解析——ts 实为入站兜底，误标 wecom 即说谎（审订显式要求）
        String xml = """
                <xml>
                   <ToUserName><![CDATA[ww_corp]]></ToUserName>
                   <FromUserName><![CDATA[u-4]]></FromUserName>
                   <CreateTime>abc</CreateTime>
                   <MsgType><![CDATA[text]]></MsgType>
                   <Content><![CDATA[x]]></Content>
                   <MsgId>792</MsgId>
                </xml>
                """;
        long before = System.currentTimeMillis() / 1000;
        UnifiedMessage m = normalizer.normalize(xml, bot);
        assertTrue(Math.abs(m.ts() - before) <= 2, "不可解析取当前秒兜底");
        assertEquals(TsSource.RELAY_INGEST, m.tsSource(), "存在但不可解析同 relay_ingest");
    }

    @Test
    void appchatCallbackCarriesChatId() {
        String xml = """
                <xml>
                   <ToUserName><![CDATA[ww_corp]]></ToUserName>
                   <FromUserName><![CDATA[u-2]]></FromUserName>
                   <CreateTime>1700000099</CreateTime>
                   <MsgType><![CDATA[text]]></MsgType>
                   <Content><![CDATA[群消息]]></Content>
                   <MsgId>790</MsgId>
                   <ChatId><![CDATA[oc_group]]></ChatId>
                </xml>
                """;
        UnifiedMessage m = normalizer.normalize(xml, bot);
        assertEquals("oc_group", m.chatId());
        assertEquals("群消息", m.content());
    }
}
