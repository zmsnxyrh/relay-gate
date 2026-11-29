package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditLogger;
import com.relaygate.archive.ArchiveRecorder;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.config.RelayProperties;
import com.relaygate.queue.MessageIdIndex;
import com.relaygate.sender.ApiKeyGuard;
import com.relaygate.sender.SendRequest;
import com.relaygate.sender.SendServiceImpl;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 40008 回归（真组件串联：SendServiceImpl → LongConnResponder → StreamPusher / WsBotConnection，
 * 仅 Redis 侧 mock）：流式 bot 的 send 以 stream 终帧定稿入站气泡流后必须收口——否则其后 StreamPusher
 * tick 会对同一气泡补发一帧空内容终帧（空闲收尾后的既有路径，打在已定稿的回答上）。
 */
@ExtendWith(MockitoExtension.class)
class SendStreamFinishClosesSessionTest {

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String INDEX_JSON =
            "{\"botKey\":\"demo\",\"responseUrl\":\"\",\"mode\":\"longconn\",\"reqId\":\"req-1\","
                    + "\"chatId\":\"oc-1\",\"userId\":\"u-1\"}";

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    @Mock
    private StreamSessionManager streamSessionManager;

    @Mock
    private BotConfigRegistry botConfigRegistry;

    @Mock
    private MessageIdIndex messageIdIndex;

    @Mock
    private ArchiveRecorder archiveRecorder;

    /** 逐帧出站审计 mock */
    @Mock
    private StreamFrameAudit streamFrameAudit;

    private WsTestSupport.FakeTransport transport;

    private StreamPusher pusher;

    private SendServiceImpl sendService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        transport = new WsTestSupport.FakeTransport();
        WsConnectionRegistry registry = new WsConnectionRegistry();
        registry.register("demo", WsTestSupport.subscribedConnection(
                transport, new WsTestSupport.FakeTiming(), new WsTestSupport.RecordingCallback()));
        DegradedState degradedState = new DegradedState(
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
        pusher = new StreamPusher(streamSessionManager, registry, botConfigRegistry, new RelayProperties(),
                new PromptTemplates(new RelayProperties()), degradedState,
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()), messageIdIndex,
                archiveRecorder, streamFrameAudit);
        sendService = new SendServiceImpl(redisTemplate, botConfigRegistry, degradedState, new ApiKeyGuard(),
                new LongConnResponder(registry, redisTemplate, pusher, streamSessionManager, streamFrameAudit),
                new RelayProperties(), archiveRecorder,
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOps);
        lenient().when(botConfigRegistry.getBot("demo")).thenReturn(Optional.of(bot()));
    }

    @Test
    void sendFinishFrameClosesSessionSoPusherEmitsNoEmptyFinalizeAfterwards() throws Exception {
        pusher.register("mid-1", "demo", "req-1");   // 入站首帧 ack 成功后的常态：清单在册
        when(valueOps.getAndDelete("relay:msgid:mid-1")).thenReturn(INDEX_JSON);

        // send 同步等平台 ack：另起线程发，本线程核对帧后回 ack
        java.util.concurrent.CompletableFuture<Void> sending = java.util.concurrent.CompletableFuture.runAsync(
                () -> sendService.send(new SendRequest("mid-1", "text", "最终回答"), "agent-key", false));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        JsonNode frame = MAPPER.readTree(transport.sentJsonContaining("\"finish\":true"));
        assertEquals("mid-1", frame.path("body").path("stream").path("id").asText(), "流 id 复用 messageId");
        assertEquals("最终回答", frame.path("body").path("stream").path("content").asText(), "终帧携全文");
        assertEquals("req-1", frame.path("headers").path("req_id").asText(), "req_id 透传");
        transport.ackSentContaining("\"finish\":true", 0);
        sending.join();
        verify(valueOps).set(eq("relay:msgid:mid-1:used"), eq("1"), any(Duration.class));

        // 收口：会话置位 + 出清单
        verify(streamSessionManager).closeBySend("mid-1", "最终回答");
        assertEquals(0, pusher.activeCount());

        // 即使会话此后呈「空闲收尾已置 finish=1」形态，推送器也不再对该气泡发任何帧
        // （收口后清单已空，本桩不会被读到——lenient；去掉收口则由下面的帧数断言抓到）
        lenient().when(streamSessionManager.peek("mid-1")).thenReturn(
                new StreamSessionManager.PeekResult(true, "", 0, true, System.currentTimeMillis()));
        pusher.tick();
        pusher.tick();
        assertEquals(1, transport.sent.size(), "仅 send 的终帧一帧，不得补发空内容终帧: " + transport.sent);
    }

    @Test
    void controlUnfinishedRegistrationEmitsNoEmptyFinalizeAnymore() {
        // 对照：清单仍在册的会话被空闲收尾置 finish=1 且缓冲为空时，
        // tick **不再发任何帧**——空串 finish=清空用户气泡（E5c 实锤），空缓冲收尾只出清单+置收口
        pusher.register("mid-2", "demo", "req-2");
        when(streamSessionManager.peek("mid-2")).thenReturn(
                new StreamSessionManager.PeekResult(true, "", 0, true, System.currentTimeMillis()));
        pusher.tick();
        org.junit.jupiter.api.Assertions.assertTrue(transport.sent.isEmpty(),
                "空缓冲收尾不得推空串终帧（清空气泡雷）: " + transport.sent);
        org.junit.jupiter.api.Assertions.assertEquals(0, pusher.activeCount(), "空收尾出清单");
        verify(streamSessionManager).markFinalAck("mid-2", "1");
    }

    private static BotRuntimeConfig bot() {
        return new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.LONGCONN, "bot-1", "sec", "http://agent-svc", "agent-key",
                Set.of("text"), true, null, java.util.Map.of(), java.util.Map.of(), true);
    }
}
