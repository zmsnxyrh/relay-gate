package com.relaygate.sender;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.config.RelayProperties;
import com.relaygate.longconn.LongConnResponder;
import com.relaygate.longconn.WsFrame;
import com.relaygate.longconn.WsFrames;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * longconn send 通道单测：平台 ack 后才消耗（DEL+墓碑 24h）、
 * 写出失败复活索引不消耗（503 可重试）、peer 转发防环；帧式按 bot 判型
 * ：流式 bot 发 stream 终帧（流 id=messageId）并收口会话、
 * 平台回 40008 降级 text、非流式 bot 沿用 text 帧。
 */
@ExtendWith(MockitoExtension.class)
class SendServiceImplLongConnTest {

    private static final String INDEX_JSON =
            "{\"botKey\":\"demo\",\"responseUrl\":\"\",\"mode\":\"longconn\",\"reqId\":\"req-1\","
                    + "\"chatId\":\"oc-1\",\"userId\":\"u-1\"}";

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    @Mock
    private LongConnResponder longConnResponder;

    /** 归档记录器 mock */
    @Mock
    private com.relaygate.archive.ArchiveRecorder archiveRecorder;

    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

    private SendServiceImpl sendService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOps);
        lenient().when(valueOps.getAndDelete("relay:msgid:mid-1")).thenReturn(INDEX_JSON);
        sendService = newService(registry(true));
    }

    @Test
    void platformAckArchivesReplySend() {
        // v2.7  出·send 成功（longconn WS 直发形态）
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("归档的回复", new WsFrame.Ack(0, "ok"));
        sendService.send(new SendRequest("mid-1", "text", "归档的回复"), "agent-key", false);
        org.mockito.Mockito.verify(archiveRecorder).recordReply(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(com.relaygate.archive.ArchiveCapturePoint.REPLY_SEND),
                org.mockito.ArgumentMatchers.eq(""),
                org.mockito.ArgumentMatchers.eq("mid-1"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("text"),
                org.mockito.ArgumentMatchers.eq("归档的回复"));
    }

    @Test
    void holderWithPlatformAckConsumesAfterAck() {
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(0, "ok"));
        sendService.send(request(), "agent-key", false);
        // 消耗点=平台确认：used 墓碑 24h（v2.6），且索引未被复活
        verify(valueOps).set(eq("relay:msgid:mid-1:used"), eq("1"), eq(Duration.ofHours(24)));
        verify(valueOps, never()).set(eq("relay:msgid:mid-1"), anyString(), any(Duration.class));
    }

    @Test
    void streamingBotFinishesInboundStreamWithMessageIdAsStreamIdThenClosesSession() {
        // 40008 回归：流式 bot 的 send=对入站气泡流的收尾拍——stream.id 复用 messageId（新建=群里第二条
        // 孤立消息）、content 全文、finish=true；ack 后先收口会话（防 StreamPusher 补发空终帧）再消耗
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(0, "ok"));
        sendService.send(request(), "agent-key", false);
        verify(longConnResponder, never()).respondText(anyString(), anyString(), anyString());
        InOrder order = inOrder(longConnResponder, valueOps);
        order.verify(longConnResponder).closeStream("mid-1", "回复内容");
        order.verify(valueOps).set(eq("relay:msgid:mid-1:used"), eq("1"), eq(Duration.ofHours(24)));
    }

    @Test
    void illegalMsgtypeOnStreamFallsBackToTextAndConsumes() {
        // 平台对 stream 终帧回 40008（text 型 bot 兜底）：降级 text 帧，ack 后照常消耗、不复活
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(WsFrames.ERRCODE_ILLEGAL_MSGTYPE, "不合法的消息类型"));
        when(longConnResponder.respondText(eq("demo"), eq("req-1"), eq("回复内容")))
                .thenReturn(CompletableFuture.completedFuture(new WsFrame.Ack(0, "ok")));
        sendService.send(request(), "agent-key", false);
        verify(valueOps).set(eq("relay:msgid:mid-1:used"), eq("1"), eq(Duration.ofHours(24)));
        verify(valueOps, never()).set(eq("relay:msgid:mid-1"), anyString(), any(Duration.class));
        // text 帧定稿：无气泡流可收
        verify(longConnResponder, never()).closeStream(anyString(), anyString());
    }

    @Test
    void bothFramesRejectedRestoresIndexAndCountsSingleFailure() {
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(WsFrames.ERRCODE_ILLEGAL_MSGTYPE, "不合法的消息类型"));
        when(longConnResponder.respondText(eq("demo"), eq("req-1"), eq("回复内容")))
                .thenReturn(CompletableFuture.completedFuture(
                        new WsFrame.Ack(WsFrames.ERRCODE_ILLEGAL_MSGTYPE, "不合法的消息类型")));
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", false));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        assertTrue(e.getMessage().contains("frame=text"), "日志须能分辨被拒帧式: " + e.getMessage());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
        verify(valueOps, never()).set(eq("relay:msgid:mid-1:used"), anyString(), any(Duration.class));
        // 一次 send 只记一次 ws_fail（降级尝试不重复计数）
        assertEquals(1.0, meterRegistry.find("relay_send_total").tag("result", "ws_fail").counter().count());
        verify(longConnResponder, never()).closeStream(anyString(), anyString());
    }

    @Test
    void streamRejectedWithOtherErrcodeDoesNotFallBack() {
        // 仅 40008 触发降级；其余 errcode（如频率超限）直接失败——不拿 text 帧二次轰炸平台
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(45009, "频率超限"));
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", false));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        assertTrue(e.getMessage().contains("frame=stream"), e.getMessage());
        verify(longConnResponder, never()).respondText(anyString(), anyString(), anyString());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
    }

    @Test
    void streamWriteFailureRestoresIndexWithoutConsuming() {
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        when(longConnResponder.respondStream(eq("demo"), eq("req-1"), eq("mid-1"), eq("回复内容"), eq(true)))
                .thenReturn(CompletableFuture.failedFuture(
                        new RelayException(ErrorCode.WS_UNAVAILABLE, "ack 超时")));
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", false));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
        verify(longConnResponder, never()).closeStream(anyString(), anyString());
    }

    @Test
    void nonStreamingBotKeepsTextFrame() {
        // 非流式 bot 入站不挂气泡流：沿用 text 帧（单帧「创建+finish」落地性未验证，不作默认）
        SendServiceImpl nonStreaming = newService(registry(false));
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        when(longConnResponder.respondText(eq("demo"), eq("req-1"), eq("回复内容")))
                .thenReturn(CompletableFuture.completedFuture(new WsFrame.Ack(0, "ok")));
        nonStreaming.send(request(), "agent-key", false);
        verify(longConnResponder, never()).respondStream(
                anyString(), anyString(), anyString(), anyString(), anyBoolean());
        verify(longConnResponder, never()).closeStream(anyString(), anyString());
        verify(valueOps).set(eq("relay:msgid:mid-1:used"), eq("1"), eq(Duration.ofHours(24)));
    }

    @Test
    void platformRejectsRestoresIndexWithoutConsuming() {
        when(longConnResponder.holdsConnection("demo")).thenReturn(true);
        stubStreamAck("回复内容", new WsFrame.Ack(400, "bad request"));
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", false));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
        verify(valueOps, never()).set(eq("relay:msgid:mid-1:used"), anyString(), any(Duration.class));
    }

    @Test
    void nonHolderWithoutPeerConfigReturns503WithRestore() {
        when(longConnResponder.holdsConnection("demo")).thenReturn(false);
        when(longConnResponder.ownerInstanceId("demo")).thenReturn("pod-2");
        // peer-url-template 未配置（默认空）
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", false));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
    }

    @Test
    void forwardedRequestOnNonHolderDoesNotForwardAgain() {
        // 防环：转发请求到达非持主 Pod（切主窗口）直接 503，不再查 owner/二次转发
        when(longConnResponder.holdsConnection("demo")).thenReturn(false);
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(request(), "agent-key", true));
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
        verify(longConnResponder, never()).ownerInstanceId(anyString());
        verify(valueOps).set(eq("relay:msgid:mid-1"), eq(INDEX_JSON), eq(Duration.ofHours(24)));
    }

    @Test
    void webhookEntryWithoutResponseUrlStillRejected() {
        lenient().when(valueOps.getAndDelete("relay:msgid:mid-2"))
                .thenReturn("{\"botKey\":\"demo\",\"responseUrl\":\"\",\"mode\":\"webhook\"}");
        RelayException e = assertThrows(RelayException.class,
                () -> sendService.send(new SendRequest("mid-2", "text", "x"), "agent-key", false));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }

    /** 流式 bot 的 stream 终帧 ack 桩（流 id=messageId、全文、finish=true） */
    private void stubStreamAck(String content, WsFrame.Ack ack) {
        when(longConnResponder.respondStream(eq("demo"), eq("req-1"), eq("mid-1"), eq(content), eq(true)))
                .thenReturn(CompletableFuture.completedFuture(ack));
    }

    private SendServiceImpl newService(BotConfigRegistry botRegistry) {
        return new SendServiceImpl(redisTemplate, botRegistry, new DegradedState(
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry())),
                new ApiKeyGuard(), longConnResponder, new RelayProperties(),
                archiveRecorder, new AuditLogger(true), new RelayMetrics(meterRegistry));
    }

    private static SendRequest request() {
        return new SendRequest("mid-1", "text", "回复内容");
    }

    private static BotConfigRegistry registry(boolean streaming) {
        return new BotConfigRegistry() {
            @Override
            public java.util.Optional<BotRuntimeConfig> getBot(String botKey) {
                return "demo".equals(botKey) ? java.util.Optional.of(bot(streaming)) : java.util.Optional.empty();
            }

            @Override
            public java.util.Collection<BotRuntimeConfig> enabledBots() {
                return java.util.List.of(bot(streaming));
            }

            @Override
            public boolean refreshNow() {
                return true;
            }
        };
    }

    private static BotRuntimeConfig bot(boolean streaming) {
        return new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.LONGCONN, "bot-1", "sec", "http://agent-svc", "agent-key",
                Set.of("text"), streaming, null, java.util.Map.of(), java.util.Map.of(), true);
    }
}
