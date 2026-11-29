package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.stream.StreamSessionManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 长连接出站门面单测（send 通道 WS 适配）：stream 终帧复用入站气泡流 id、
 * 全量内容、finish 收尾；未持连即失败；send 定稿后先出推送清单再置会话收口。
 */
@ExtendWith(MockitoExtension.class)
class LongConnResponderTest {

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Mock
    private WsConnectionRegistry connectionRegistry;

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamPusher streamPusher;

    @Mock
    private StreamSessionManager streamSessionManager;

    @Mock
    private WsBotConnection connection;

    /** 逐帧出站审计 mock */
    @Mock
    private StreamFrameAudit streamFrameAudit;

    private LongConnResponder responder;

    @BeforeEach
    void setUp() {
        responder = new LongConnResponder(connectionRegistry, redisTemplate, streamPusher,
                streamSessionManager, streamFrameAudit);
    }

    @Test
    void respondStreamReusesStreamIdWithFullContentAndFinish() throws Exception {
        // send 的收尾拍：stream.id=入站气泡流 id（不得新建）、content 全文、finish=true、req_id 透传
        WsFrame.Ack ack = new WsFrame.Ack(0, "ok");
        when(connectionRegistry.get("demo")).thenReturn(Optional.of(connection));
        when(connection.send(eq("req-1"), anyString())).thenReturn(CompletableFuture.completedFuture(ack));
        CompletableFuture<WsFrame.Ack> future = responder.respondStream("demo", "req-1", "mid-1", "回答全文", true);
        ArgumentCaptor<String> frame = ArgumentCaptor.forClass(String.class);
        verify(connection).send(eq("req-1"), frame.capture());
        JsonNode root = MAPPER.readTree(frame.getValue());
        assertEquals("aibot_respond_msg", root.path("cmd").asText());
        assertEquals("req-1", root.path("headers").path("req_id").asText());
        assertEquals("stream", root.path("body").path("msgtype").asText());
        assertEquals("mid-1", root.path("body").path("stream").path("id").asText());
        assertEquals("回答全文", root.path("body").path("stream").path("content").asText());
        assertTrue(root.path("body").path("stream").path("finish").asBoolean());
        assertSame(ack, future.join());
    }

    @Test
    void respondStreamAuditedAsSendFinishFrame() {
        // 逐帧出站审计：send 终帧按字节记录（与推送侧 refresh 帧同序列可对照）
        WsFrame.Ack ack = new WsFrame.Ack(0, "ok");
        when(connectionRegistry.get("demo")).thenReturn(Optional.of(connection));
        when(connection.send(eq("req-1"), anyString())).thenReturn(CompletableFuture.completedFuture(ack));
        responder.respondStream("demo", "req-1", "mid-1", "回答全文", true).join();
        verify(streamFrameAudit).record(eq("demo"), eq("mid-1"), eq("req-1"),
                eq(StreamFrameAudit.TYPE_SEND_FINISH), eq(12),   // “回答全文”UTF-8 12 字节
                isNull(), isNull(), eq(true), anyLong(), isNull(), eq(0));
    }

    @Test
    void respondStreamFailAckAuditedWithErrcode() {
        // 平台拒绝：err 必含 errcode
        when(connectionRegistry.get("demo")).thenReturn(Optional.of(connection));
        when(connection.send(eq("req-1"), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new WsFrame.Ack(40008, "不合法的消息类型")));
        responder.respondStream("demo", "req-1", "mid-1", "x", true).join();
        verify(streamFrameAudit).record(eq("demo"), eq("mid-1"), eq("req-1"),
                eq(StreamFrameAudit.TYPE_SEND_FINISH), eq(1),
                isNull(), isNull(), eq(false), anyLong(),
                org.mockito.ArgumentMatchers.argThat(e -> e != null && e.startsWith("errcode=40008")),
                eq(0));
    }

    @Test
    void respondStreamWithoutConnectionFailsWithoutWriting() {
        // 未持连：future 异常完成（调用方走 peer 转发或 503），不触连接
        when(connectionRegistry.get("demo")).thenReturn(Optional.empty());
        CompletableFuture<WsFrame.Ack> future = responder.respondStream("demo", "req-1", "mid-1", "x", true);
        assertTrue(future.isCompletedExceptionally());
        verifyNoInteractions(connection);
    }

    @Test
    void closeStreamUnregistersPusherBeforeMarkingSession() {
        // 顺序：先出推送清单（立刻停发帧），再置会话收口（finish/finalAck）
        responder.closeStream("mid-1", "回答全文");
        InOrder order = inOrder(streamPusher, streamSessionManager);
        order.verify(streamPusher).unregister("mid-1");
        order.verify(streamSessionManager).closeBySend("mid-1", "回答全文");
    }
}
