package com.relaygate.archive;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotType;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 归档记录器单测：ULID 格式/序、direction 小写序列化（Grafana 查询依赖）、
 * best-effort 写失败不抛（默认）/ fail-closed 入站抛 ARCHIVE_WRITE_FAILED。
 */
class ArchiveRecorderTest {

    private RelayProperties properties;

    private SimpleMeterRegistry registry;

    private RelayMetrics metrics;

    @BeforeEach
    void setUp() {
        properties = new RelayProperties();
        registry = new SimpleMeterRegistry();
        metrics = new RelayMetrics(registry);
    }

    @Test
    void ulidIs26CharsTimeOrderedAndCollisionFree() {
        String first = Ulid.next();
        assertEquals(26, first.length(), "ULID 固定 26 字符");
        assertTrue(first.matches("[0-9A-HJKMNP-TV-Z]{26}"), "Crockford Base32 字母表（无 I/L/O/U）");
        String second = Ulid.next();
        assertTrue(second.compareTo(first) > 0, "字典序即时间序（游标分页依赖）");
        // 同毫秒并发批次不碰撞（16bit 同毫秒计数 + 随机）
        Set<String> batch = new HashSet<>();
        for (int i = 0; i < 10_000; i++) {
            batch.add(Ulid.next());
        }
        assertEquals(10_000, batch.size(), "同批万级不碰撞");
        assertNotEquals(first, second);
    }

    @Test
    void directionAndChannelSerializeLowercaseForGrafanaQueries() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String json = mapper.writeValueAsString(ArchiveDirection.IN);
        assertEquals("\"in\"", json, "Grafana 面板 Lucene direction:in 依赖小写码值");
        assertEquals("\"out\"", mapper.writeValueAsString(ArchiveDirection.OUT));
        assertEquals("\"system\"", mapper.writeValueAsString(ArchiveChannel.SYSTEM));
    }

    @Test
    void bestEffortDefaultSwallowsWriteFailure() {
        // 默认 fail-closed=false：写失败仅指标+debug，不抛
        ArchiveRecorder recorder = new FailingRecorder(properties, metrics);
        recorder.recordInbound(msg(), "mid-1", ArchiveCapturePoint.ENQUEUED, null);
        assertTrue(registry.get(ArchiveRecorder.METRIC_CAPTURE_FAILURES).counter().count() >= 1,
                "失败指标已计");
    }

    @Test
    void failClosedThrowsArchiveWriteFailedOnInboundOnly() {
        properties.getArchive().setFailClosed(true);
        ArchiveRecorder recorder = new FailingRecorder(properties, metrics);
        RelayException e = assertThrows(RelayException.class, () ->
                recorder.recordInbound(msg(), "mid-1", ArchiveCapturePoint.ENQUEUED, null));
        assertEquals(ErrorCode.ARCHIVE_WRITE_FAILED, e.getErrorCode());
        // 出站恒 best-effort：不抛
        recorder.recordReply(bot(), ArchiveCapturePoint.REPLY_SEND, "", "mid-1", "", "",
                "text", "内容");
    }

    private static UnifiedMessage msg() {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat-1", "u-1", "text",
                "归档内容", "m-1", null, null, null, null, "{}", 1700000000L, null);
    }

    private static com.relaygate.config.BotRuntimeConfig bot() {
        return new com.relaygate.config.BotRuntimeConfig("demo", BotType.SMART, "ww", null,
                null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
                "http://wb", "key", Set.of("text"), true, null, java.util.Map.of(),
                java.util.Map.of(), true);
    }

    /** 写入必失败的测试替身（writeLine 可重写注入故障） */
    static final class FailingRecorder extends ArchiveRecorder {
        FailingRecorder(RelayProperties properties, RelayMetrics metrics) {
            super(properties, metrics);
        }

        @Override
        void writeLine(String json) {
            throw new IllegalStateException("模拟磁盘满");
        }
    }
}
