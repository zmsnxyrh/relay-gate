package com.relaygate.longconn;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.longconn.WsTestSupport.FakeTiming;
import com.relaygate.longconn.WsTestSupport.FakeTransport;
import com.relaygate.longconn.WsTestSupport.RecordingCallback;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 连接状态机单测（fake 传输/时钟）：订阅/退避重连/心跳判死/被踢不重连/发送 ack 匹配/分片聚合。
 */
class WsBotConnectionTest {

    @Test
    void subscribesAfterOpenAndAck() {
        FakeTransport transport = new FakeTransport();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(
                transport, new FakeTiming(), callback);
        assertTrue(connection.isSubscribed());
        assertTrue(callback.events.contains("subscribed"));
    }

    @Test
    void subscribeRejectionSchedulesBackoffReconnect() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.newConnection(transport, timing, callback);
        connection.start();
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        transport.ackSentContaining("aibot_subscribe", 400);   // 订阅被拒 → 退避重连（频率保护不重锤）
        WsTestSupport.awaitTrue(() -> callback.events.contains("disconnected"));
        assertTrue(transport.closed);
        assertEquals(1, timing.pendingOneShots());   // 1s 基数退避已排
        timing.advance(1000);   // 到期重连：重新建连+订阅
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
    }

    @Test
    void inboundMessageDispatchedToCallback() {
        FakeTransport transport = new FakeTransport();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, new FakeTiming(), callback);
        transport.fireText("""
                {"cmd":"aibot_msg_callback","headers":{"req_id":"r-1"},
                 "body":{"msgid":"m-1","msgtype":"text","text":{"content":"hi"}}}
                """);
        assertEquals(1, callback.messages.size());
        assertEquals("r-1", callback.messages.get(0).reqId());
        assertEquals("m-1", callback.messages.get(0).body().path("msgid").asText());
    }

    @Test
    void fragmentedTextIsAggregated() {
        FakeTransport transport = new FakeTransport();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, new FakeTiming(), callback);
        transport.fireFragmented(
                "{\"cmd\":\"aibot_msg_callback\",\"headers\":{\"req_id\":\"r-2\"},",
                "\"body\":{\"msgid\":\"m-2\"}}");
        assertEquals(1, callback.messages.size());
        assertEquals("m-2", callback.messages.get(0).body().path("msgid").asText());
    }

    @Test
    void disconnectedEventKicksWithoutReconnect() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        transport.fireText("""
                {"cmd":"aibot_event_callback","headers":{"req_id":"r-3"},
                 "body":{"msgtype":"event","event":{"eventtype":"disconnected_event"}}}
                """);
        assertTrue(callback.events.contains("kicked"));
        assertEquals(WsBotConnection.State.SHUTDOWN, connection.state());
        assertEquals(0, timing.pendingOneShots());   // 被踢不重连
    }

    @Test
    void purposefulShutdownDoesNotReconnect() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        connection.shutdown();
        assertTrue(transport.closed);
        transport.fireClose();   // 关闭回调不得触发重连
        assertEquals(0, timing.pendingOneShots());
        assertFalse(callback.events.contains("disconnected"));
    }

    @Test
    void unexpectedCloseSchedulesReconnect() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        transport.fireClose();
        WsTestSupport.awaitTrue(() -> callback.events.contains("disconnected"));
        assertEquals(1, timing.pendingOneShots());
    }

    @Test
    void unhealthyTimerCountsWhileReconnectFailingAndResetsOnSubscribe() {
        //  后补：断开起算、重连失败持续计时、订阅成功清零——健康让主判定输入
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        assertEquals(0, connection.unhealthyForMillis());
        transport.fireClose();   // 意外断连 → 失联起算
        WsTestSupport.awaitTrue(() -> callback.events.contains("disconnected"));
        timing.advance(61_000);   // 退避重连到点（期间视为一直失败：不再 fireOpen）
        assertTrue(connection.unhealthyForMillis() >= 61_000,
                "重连失败持续计时（实际 " + connection.unhealthyForMillis() + "ms）");
        // 重连成功：transport.fireOpen + 订阅 ack → 计时清零
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        transport.ackSentContaining("aibot_subscribe", 0);
        WsTestSupport.awaitTrue(connection::isSubscribed);
        assertEquals(0, connection.unhealthyForMillis());
    }

    @Test
    void purposefulShutdownResetsUnhealthyTimer() {
        // 主动关闭（让主/下线）不构成「失联」，计时清零
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        transport.fireClose();
        WsTestSupport.awaitTrue(() -> callback.events.contains("disconnected"));
        timing.advance(5_000);
        connection.shutdown();
        assertEquals(0, connection.unhealthyForMillis());
    }

    @Test
    void startResetsFromShutdownForLeadershipReacquire() {
        // 失主 shutdown（终态）后重抢主 → start() 复位重启
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        connection.shutdown();
        assertEquals(WsBotConnection.State.SHUTDOWN, connection.state());
        connection.start();   // 重抢主复用同一上下文
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        transport.ackSentContaining("aibot_subscribe", 0);
        WsTestSupport.awaitTrue(connection::isSubscribed);
        assertEquals(WsBotConnection.State.SUBSCRIBED, connection.state());
    }

    @Test
    void restartFromShutdownClearsStaleOutbox() throws Exception {
        // v2.9  加固：复位清空出站队列——让主时未发出的陈旧帧不得窜入新连接
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        // 反射注入陈旧出站帧（模拟 writer 取走前让主：正常路径竞态难以稳定构造）
        java.lang.reflect.Field outboxField = WsBotConnection.class.getDeclaredField("outbox");
        outboxField.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.concurrent.LinkedBlockingQueue<Object> outbox =
                (java.util.concurrent.LinkedBlockingQueue<Object>) outboxField.get(connection);
        outbox.clear();
        outbox.offer(new Object());
        connection.shutdown();
        connection.start();
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        transport.ackSentContaining("aibot_subscribe", 0);
        WsTestSupport.awaitTrue(connection::isSubscribed);
        // 新连接只有新订阅帧：陈旧占位已被清空（写出的均为合法 WS 帧 JSON，无toString裸对象）
        assertTrue(transport.sent.stream().allMatch(s -> s.contains("\"cmd\"")),
                "复位后出站均为新帧（陈旧队列已清空）: " + transport.sent);
    }

    @Test
    void sendFailsWhenNotSubscribed() {
        FakeTransport transport = new FakeTransport();
        WsBotConnection connection = WsTestSupport.newConnection(transport, new FakeTiming(), new RecordingCallback());
        CompletableFuture<WsFrame.Ack> future = connection.send("r-x", "{}");
        RelayException e = (RelayException) assertThrows(Exception.class, future::join).getCause();
        assertEquals(ErrorCode.WS_UNAVAILABLE, e.getErrorCode());
    }

    @Test
    void sendCompletesOnMatchingAck() {
        FakeTransport transport = new FakeTransport();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, new FakeTiming(), new RecordingCallback());
        CompletableFuture<WsFrame.Ack> future = connection.send("r-9",
                WsFrames.respondText("r-9", "hello"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        transport.ackSentContaining("aibot_respond_msg", 0);
        WsFrame.Ack ack = future.join();   // 匹配 req_id 的 ack 完成 future
        assertTrue(ack.ok());
    }

    @Test
    void heartbeatDeathTriggersReconnect() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.subscribedConnection(transport, timing, callback);
        // 无任何入站帧推进 lastAckAt：超 heartbeatDeadAfter(75s) 判死
        timing.runFixedRate();
        timing.advance(30_000);
        timing.runFixedRate();   // 30s 心跳：仍存活（75s 未到），发 ping
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"cmd\":\"ping\"") != null);
        transport.ackSentContaining("\"cmd\":\"ping\"", 0);
        timing.advance(76_000);
        timing.runFixedRate();   // 再探：超时判死
        WsTestSupport.awaitTrue(() -> callback.events.contains("disconnected"));
        assertEquals(1, timing.pendingOneShots());
    }

    @Test
    void reconnectDelayGrowsExponentiallyAndCaps() {
        FakeTransport transport = new FakeTransport();
        FakeTiming timing = new FakeTiming();
        RecordingCallback callback = new RecordingCallback();
        WsBotConnection connection = WsTestSupport.newConnection(transport, timing, callback);
        connection.start();
        transport.fireOpen();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        // 连续 3 次订阅失败：1s → 2s → 4s（1_000 基数，上限 30_000）
        long[] delays = new long[3];
        for (int i = 0; i < 3; i++) {
            int minSent = i + 1;
            transport.ackSentContaining("aibot_subscribe", 400);
            WsTestSupport.awaitTrue(() -> timing.pendingOneShots() == 1);   // 上一轮重连任务已被消费
            WsTestSupport.FakeTiming.Task task = timing.tasks.stream()
                    .filter(t -> !t.fixedRate() && !t.cancelled().get()).reduce((a, b) -> b).orElseThrow();
            delays[i] = task.at() - timing.now;
            timing.advance(task.at() - timing.now);   // 到期 → 重连
            transport.fireOpen();
            WsTestSupport.awaitTrue(() -> transport.sent.size() > minSent);   // 新订阅帧已入队
        }
        assertEquals(1000, delays[0]);
        assertEquals(2000, delays[1]);
        assertEquals(4000, delays[2]);
    }
}
