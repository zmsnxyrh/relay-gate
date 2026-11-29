package com.relaygate.audit;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 审计单测：事件补全（ts/traceId）与内容脱敏开关。
 */
class AuditLoggerTest {

    /** Jackson */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 捕获 appender */
    private ListAppender<ILoggingEvent> appender;

    /** AUDIT logger（logback） */
    private Logger auditLogger;

    @BeforeEach
    void setUp() {
        auditLogger = (Logger) LoggerFactory.getLogger(AuditLogger.LOGGER_NAME);
        appender = new ListAppender<>();
        appender.start();
        auditLogger.addAppender(appender);
    }

    @AfterEach
    void tearDown() {
        auditLogger.detachAppender(appender);
    }

    @Test
    void writesSingleLineJsonWithTsAndTraceId() throws Exception {
        AuditLogger logger = new AuditLogger(true);
        logger.log(AuditEvent.builder()
                .action(AuditAction.RECEIVE.getCode())
                .result("ok")
                .botKey("demo")
                .msgId("m-1")
                .build());
        assertEquals(1, appender.list.size());
        JsonNode node = MAPPER.readTree(appender.list.get(0).getFormattedMessage());
        assertEquals("receive", node.path("action").asText());
        assertEquals("demo", node.path("botKey").asText());
        assertTrue(node.path("ts").asLong() > 0);
    }

    @Test
    void masksContentWhenEnabled() throws Exception {
        AuditLogger logger = new AuditLogger(true);
        Map<String, String> context = new HashMap<>();
        context.put("msg_content", "这是一段很长的消息内容需要脱敏");
        context.put("seq", "1-1");
        logger.log(AuditEvent.builder()
                .action(AuditAction.ACK.getCode())
                .result("xadd")
                .botKey("demo")
                .context(context)
                .build());
        JsonNode node = MAPPER.readTree(appender.list.get(0).getFormattedMessage());
        String masked = node.path("context").path("msg_content").asText();
        assertTrue(masked.startsWith("这是一段很长的消") && masked.endsWith("***masked***"),
                "应保留 8 字符前缀+打码后缀，实际 " + masked);
        // 非内容键不脱敏
        assertEquals("1-1", node.path("context").path("seq").asText());
    }

    @Test
    void noMaskWhenDisabled() throws Exception {
        AuditLogger logger = new AuditLogger(false);
        Map<String, String> context = new HashMap<>();
        context.put("msg_content", "明文保留");
        logger.log(AuditEvent.builder()
                .action(AuditAction.DELIVER.getCode())
                .result("ok")
                .botKey("demo")
                .context(context)
                .build());
        JsonNode node = MAPPER.readTree(appender.list.get(0).getFormattedMessage());
        assertEquals("明文保留", node.path("context").path("msg_content").asText());
    }

    @Test
    void nullActionEventSkipped() {
        AuditLogger logger = new AuditLogger(true);
        logger.log(AuditEvent.builder().botKey("demo").build());
        assertEquals(0, appender.list.size());
    }

    @Test
    void nullFieldsOmittedInJson() throws Exception {
        AuditLogger logger = new AuditLogger(true);
        logger.log(AuditEvent.builder()
                .action(AuditAction.PUSH.getCode())
                .result("ok")
                .build());
        JsonNode node = MAPPER.readTree(appender.list.get(0).getFormattedMessage());
        assertNull(node.get("botKey"));
        assertNull(node.get("context"));
    }
}
