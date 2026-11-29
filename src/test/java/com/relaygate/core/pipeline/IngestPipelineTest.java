package com.relaygate.core.pipeline;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.dedup.MsgIdDeduper;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.core.ratelimit.RateLevel;
import com.relaygate.core.ratelimit.RateLimiter;
import com.relaygate.queue.MessageProducer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 管道编排单测（纯 JUnit，fake 注入）：拦截顺序/提示文案/去重键时序（入队成功后置位，v2.3 A1）。
 */
class IngestPipelineTest {

    /** 归档记录器 mock */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder =
            org.mockito.Mockito.mock(com.relaygate.archive.ArchiveRecorder.class);

    /** 去重 fake：可注入重复结果，记录置位调用 */
    static class FakeDeduper implements MsgIdDeduper {
        boolean duplicate = false;
        final List<String> marked = new ArrayList<>();

        @Override
        public boolean isDuplicate(String botKey, String msgId) {
            return duplicate;
        }

        @Override
        public void markProcessed(String botKey, String msgId) {
            marked.add(botKey + ":" + msgId);
        }
    }

    /** 限流 fake：可注入超限层级 */
    static class FakeRateLimiter implements RateLimiter {
        RateLevel blocked = null;

        @Override
        public AcquireResult tryAcquire(String botKey, String chatId, String userId) {
            return blocked == null ? AcquireResult.pass() : AcquireResult.blocked(blocked);
        }
    }

    /** 入队 fake：可注入结果或异常 */
    static class FakeProducer implements MessageProducer {
        MessageProducer.EnqueueResult result = new MessageProducer.EnqueueResult(false, "1-1");
        RelayException failure = null;

        @Override
        public MessageProducer.EnqueueResult enqueue(UnifiedMessage message) {
            if (failure != null) {
                throw failure;
            }
            return result;
        }
    }

    /** 注册中心 fake */
    static class FakeRegistry implements BotConfigRegistry {
        final Map<String, BotRuntimeConfig> bots = new HashMap<>();

        @Override
        public Optional<BotRuntimeConfig> getBot(String botKey) {
            return Optional.ofNullable(bots.get(botKey));
        }

        @Override
        public Collection<BotRuntimeConfig> enabledBots() {
            return bots.values();
        }

        @Override
        public boolean refreshNow() {
            return true;
        }
    }

    private final FakeDeduper deduper = new FakeDeduper();
    private final FakeRateLimiter rateLimiter = new FakeRateLimiter();
    private final FakeProducer producer = new FakeProducer();
    private final FakeRegistry registry = new FakeRegistry();
    private final RelayProperties properties = new RelayProperties();
    private IngestPipeline pipeline;

    @BeforeEach
    void setUp() {
        pipeline = new IngestPipeline(properties, registry, deduper, rateLimiter, producer,
                archiveRecorder, new AuditLogger(true), new PromptTemplates(properties),
                new RelayMetrics(new SimpleMeterRegistry()));
        registry.bots.put("demo", new BotRuntimeConfig("demo", BotType.SMART, "ww", null,
                null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
                "http://agent-svc", "agent-key",
                new HashSet<>(List.of("text")), false, null, Map.of(), Map.of(), true));
    }

    /** 构造消息（ts 可指定） */
    // ------------------------------------------------------------------
    // v2.7 ：入站归档捕获点（入队成功 + 4 类拦截；去重命中不重复归档）

    @Test
    void archiveCapturedOnEnqueueSuccess() {
        pipeline.process(msg("demo", "text", "hello", nowSeconds()));
        org.mockito.Mockito.verify(archiveRecorder).recordInbound(
                org.mockito.ArgumentMatchers.any(UnifiedMessage.class),
                org.mockito.ArgumentMatchers.argThat(id -> id != null && !id.isBlank()),
                org.mockito.ArgumentMatchers.eq(com.relaygate.archive.ArchiveCapturePoint.ENQUEUED),
                org.mockito.ArgumentMatchers.isNull());
    }

    @Test
    void archiveCapturedPerInterceptReason() {
        pipeline.process(msg("demo", "text", "hello", nowSeconds() - 3600));   // 防重放
        org.mockito.Mockito.verify(archiveRecorder).recordInbound(
                org.mockito.ArgumentMatchers.any(UnifiedMessage.class),
                org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.eq(com.relaygate.archive.ArchiveCapturePoint.REJECTED_REPLAY),
                org.mockito.ArgumentMatchers.eq("anti_replay"));

        properties.setMaxMessageSizeBytes(10);
        pipeline.process(msg("demo", "text", "x".repeat(100), nowSeconds()));   // 超长
        org.mockito.Mockito.verify(archiveRecorder).recordInbound(
                org.mockito.ArgumentMatchers.any(UnifiedMessage.class),
                org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.eq(com.relaygate.archive.ArchiveCapturePoint.REJECTED_OVERSIZE),
                org.mockito.ArgumentMatchers.eq("size_exceeded"));
    }

    @Test
    void duplicateHitProducesNoContentArchive() {
        // 去重命中只记轨迹、不重复归档内容
        deduper.duplicate = true;
        pipeline.process(msg("demo", "text", "hello", nowSeconds()));
        org.mockito.Mockito.verifyNoInteractions(archiveRecorder);
    }

    @Test
    void failClosedArchiveFailurePropagatesForWeComRetry() {
        // fail-closed（合规极端场景）：归档写失败传播 → 回调 500 → 企微重试
        org.mockito.Mockito.doThrow(new com.relaygate.common.exception.RelayException(
                com.relaygate.common.exception.ErrorCode.ARCHIVE_WRITE_FAILED, "磁盘满"))
                .when(archiveRecorder).recordInbound(org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any());
        assertThrows(com.relaygate.common.exception.RelayException.class,
                () -> pipeline.process(msg("demo", "text", "hello", nowSeconds())));
    }

    private UnifiedMessage msg(String botKey, String msgType, String content, long ts) {
        return new UnifiedMessage(botKey, BotType.SMART, "ww", "chat1", "user1",
                msgType, content, "m-1", null, null, "https://resp", null, "raw", ts, null);
    }

    @Test
    void acceptedMessageEnqueuesAndMarksDedupAfterEnqueue() {
        IngestOutcome outcome = pipeline.process(msg("demo", "text", "hello", nowSeconds()));
        assertTrue(outcome.accepted());
        assertNotNull(outcome.messageId());
        assertEquals("1-1", outcome.seq());
        // 去重键在入队成功后置位（v2.3 A1 时序）
        assertEquals(List.of("demo:m-1"), deduper.marked);
    }

    @Test
    void walFallbackStillAcksAndMarks() {
        producer.result = new MessageProducer.EnqueueResult(true, "wal:1:1");
        IngestOutcome outcome = pipeline.process(msg("demo", "text", "hello", nowSeconds()));
        assertTrue(outcome.accepted());
        assertTrue(outcome.viaWal());
        assertEquals("wal:1:1", outcome.seq());
        assertEquals(List.of("demo:m-1"), deduper.marked);
    }

    @Test
    void antiReplayInterceptsBeforeDedupQuery() {
        IngestOutcome outcome = pipeline.process(msg("demo", "text", "hello", nowSeconds() - 3600));
        assertIntercepted(outcome, InterceptReason.ANTI_REPLAY);
        // 拦截发生在去重置位之前：不应置位
        assertTrue(deduper.marked.isEmpty());
    }

    @Test
    void duplicateInterceptsSilently() {
        deduper.duplicate = true;
        assertIntercepted(pipeline.process(msg("demo", "text", "hello", nowSeconds())),
                InterceptReason.DUPLICATED);
    }

    @Test
    void typeFilteredInterceptsSilently() {
        assertIntercepted(pipeline.process(msg("demo", "image", "{}", nowSeconds())),
                InterceptReason.TYPE_FILTERED);
    }

    @Test
    void sizeExceededReturnsTooLargePrompt() {
        properties.setMaxMessageSizeBytes(10);
        IngestOutcome outcome = pipeline.process(msg("demo", "text", "x".repeat(100), nowSeconds()));
        assertIntercepted(outcome, InterceptReason.SIZE_EXCEEDED);
        assertEquals("消息过长，请精简后重试", outcome.prompt());
    }

    @Test
    void rateLimitedReturnsBusyPromptWithLevel() {
        rateLimiter.blocked = RateLevel.USER;
        IngestOutcome outcome = pipeline.process(msg("demo", "text", "hello", nowSeconds()));
        assertIntercepted(outcome, InterceptReason.RATE_LIMITED);
        assertEquals(RateLevel.USER, outcome.rateLevel());
        assertEquals("使用人数较多，请稍后再试", outcome.prompt());
    }

    @Test
    void perBotPromptOverridesGlobal() {
        rateLimiter.blocked = RateLevel.USER;
        registry.bots.put("demo", new BotRuntimeConfig("demo", BotType.SMART, "ww", null,
                null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
                "http://agent-svc", "agent-key",
                new HashSet<>(List.of("text")), false, null, Map.of(), Map.of("busy", "公司繁忙文案"), true));
        assertEquals("公司繁忙文案", pipeline.process(msg("demo", "text", "hello", nowSeconds())).prompt());
    }

    @Test
    void walWriteFailurePropagatesForWeComRetry() {
        producer.failure = new RelayException(ErrorCode.WAL_WRITE_FAILED, "磁盘满");
        RelayException e = assertThrows(RelayException.class,
                () -> pipeline.process(msg("demo", "text", "hello", nowSeconds())));
        assertEquals(ErrorCode.WAL_WRITE_FAILED, e.getErrorCode());
        // 入队失败不得置位去重键（企微重试须能再进来）
        assertTrue(deduper.marked.isEmpty());
    }

    @Test
    void unknownBotRejected() {
        UnifiedMessage ghost = msg("ghost", "text", "x", nowSeconds());
        RelayException e = assertThrows(RelayException.class, () -> pipeline.process(ghost));
        assertEquals(ErrorCode.BOT_NOT_FOUND, e.getErrorCode());
    }

    private void assertIntercepted(IngestOutcome outcome, InterceptReason reason) {
        assertFalse(outcome.accepted());
        assertEquals(reason, outcome.reason());
    }

    private static long nowSeconds() {
        return System.currentTimeMillis() / 1000;
    }
}
