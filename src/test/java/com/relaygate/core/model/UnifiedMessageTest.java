package com.relaygate.core.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.config.BotType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UnifiedMessage JSON 往返单测：XADD/WAL/死信/投递全链路的序列化载体（含 null 字段容错）。
 * v2.18 tsSource：旧格式无字段兜底 relay_ingest / 投递序列化值域与字段相邻性。
 */
class UnifiedMessageTest {

    /** Jackson */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void jsonRoundTripWithNullFields() throws Exception {
        UnifiedMessage src = new UnifiedMessage("demo", BotType.SMART, "ww", "", "u-1",
                "text", "内容", "m-1", "mid-1", null, null, null, "raw", 1700000000L, null);
        String json = MAPPER.writeValueAsString(src);
        UnifiedMessage back = MAPPER.readValue(json, UnifiedMessage.class);
        assertEquals(src, back);
    }

    @Test
    void jsonRoundTripWithAllFields() throws Exception {
        UnifiedMessage src = new UnifiedMessage("demo", BotType.APP, "ww", "chat", "u-1",
                "text", "内容", "m-1", "mid-1", "5-1", "https://resp", "req-1", "raw", 1700000000L,
                TsSource.WECOM);
        UnifiedMessage back = MAPPER.readValue(MAPPER.writeValueAsString(src), UnifiedMessage.class);
        assertEquals(src, back);
    }

    @Test
    void walEntryRoundTrip() throws Exception {
        UnifiedMessage msg = new UnifiedMessage("demo", BotType.SMART, "ww", "c", "u",
                "text", "x", "m", "mid", null, null, null, "raw", 1L, null);
        com.relaygate.wal.WalEntry entry = new com.relaygate.wal.WalEntry(42, msg);
        com.relaygate.wal.WalEntry back =
                MAPPER.readValue(MAPPER.writeValueAsString(entry), com.relaygate.wal.WalEntry.class);
        assertEquals(42, back.line());
        assertEquals(msg, back.message());
    }

    @Test
    void oldFormatWithoutTsSourceFallsBackToRelayIngest() throws Exception {
        // 旧格式存量条目（升级前旧 WAL 行 / PG 死信存量行 / 升级瞬间在途 stream 旧条目）：JSON 无 tsSource →
        // record 规范构造器兜底归一（WalReplayer readValue 路径同机制，勿挂 WalEntry 单点）
        String oldJson = """
                {"botKey":"demo","type":"SMART","corpId":"ww","chatId":"","userId":"u-1",
                 "msgType":"text","content":"内容","msgId":"m-1","messageId":"mid-1","seq":null,
                 "responseUrl":null,"reqId":null,"raw":"raw","ts":1700000000}
                """;
        UnifiedMessage m = MAPPER.readValue(oldJson, UnifiedMessage.class);
        assertEquals(TsSource.RELAY_INGEST, m.tsSource(), "旧格式缺 tsSource 统一兜底 relay_ingest");
        assertEquals(1700000000L, m.ts(), "兜底仅标签，不影响 ts 数值");
    }

    @Test
    void oldWalEntryLineWithoutTsSourceFallsBackToRelayIngest() throws Exception {
        String line = """
                {"line":7,"message":{"botKey":"demo","type":"SMART","corpId":"ww","chatId":"c","userId":"u",
                 "msgType":"text","content":"x","msgId":"m","messageId":"mid","seq":null,
                 "responseUrl":"https://resp","reqId":null,"raw":"raw","ts":1}}
                """;
        com.relaygate.wal.WalEntry back = MAPPER.readValue(line, com.relaygate.wal.WalEntry.class);
        assertEquals(TsSource.RELAY_INGEST, back.message().tsSource(), "旧 WAL 行缺 tsSource 兜底");
        assertEquals("https://resp", back.message().responseUrl(), "兜底不抹其余字段（send 寻址仍在）");
    }

    @Test
    void serializedTsSourceIsLowercaseAndAdjacentToTs() throws Exception {
        // 投递体序列化：tsSource 恒非空、小写、值域 {wecom, relay_ingest}，紧跟 ts 之后
        String wecom = MAPPER.writeValueAsString(new UnifiedMessage("demo", BotType.APP, "ww", "", "u",
                "text", "c", "m", "mid", null, null, null, "raw", 1700000000L, TsSource.WECOM));
        String ingest = MAPPER.writeValueAsString(new UnifiedMessage("demo", BotType.SMART, "ww", "", "u",
                "text", "c", "m", "mid", null, null, null, "raw", 1700000000L, null));
        assertTrue(wecom.endsWith("\"ts\":1700000000,\"tsSource\":\"wecom\"}"), wecom);
        assertTrue(ingest.endsWith("\"ts\":1700000000,\"tsSource\":\"relay_ingest\"}"),
                "构造传 null 同样归一为 relay_ingest: " + ingest);
    }
}
