package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * 长连接单测共用支撑：fake 传输（记录出站帧/手动驱动入站）+ fake 时钟（手动推进）。
 */
final class WsTestSupport {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WsTestSupport() {
    }

    static class FakeTransport implements WsTransport {

        volatile WsTransport.Listener listener;

        final List<String> sent = new CopyOnWriteArrayList<>();

        volatile boolean closed;

        @Override
        public java.util.concurrent.CompletableFuture<Void> connect(java.net.URI uri, Listener listener) {
            this.listener = listener;
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public java.util.concurrent.CompletableFuture<Void> sendText(String text, boolean last) {
            sent.add(text);
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            closed = true;
        }

        void fireOpen() {
            listener.onOpen();
        }

        void fireText(String json) {
            listener.onText(json, true);
        }

        void fireFragmented(String part1, String part2) {
            listener.onText(part1, false);
            listener.onText(part2, true);
        }

        void fireClose() {
            listener.onClose(1000, "test-close");
        }

        String lastSent() {
            return sent.isEmpty() ? null : sent.get(sent.size() - 1);
        }

        String sentJsonContaining(String marker) {
            return sent.stream().filter(s -> s.contains(marker)).reduce((a, b) -> b).orElse(null);
        }

        /** 以最后一帧的 req_id 回平台 ack */
        void ackLastSent(int errcode) {
            try {
                JsonNode root = MAPPER.readTree(lastSent());
                String reqId = root.path("headers").path("req_id").asText();
                fireText("{\"headers\":{\"req_id\":\"" + reqId + "\"},\"errcode\":" + errcode
                        + ",\"errmsg\":\"" + (errcode == 0 ? "ok" : "err") + "\"}");
            } catch (Exception e) {
                throw new IllegalStateException("ackLastSent 构造失败", e);
            }
        }

        /** 对包含 marker 的最近一帧回 errcode 指定 ack */
        void ackSentContaining(String marker, int errcode) {
            try {
                JsonNode root = MAPPER.readTree(sentJsonContaining(marker));
                String reqId = root.path("headers").path("req_id").asText();
                fireText("{\"headers\":{\"req_id\":\"" + reqId + "\"},\"errcode\":" + errcode
                        + ",\"errmsg\":\"" + (errcode == 0 ? "ok" : "err") + "\"}");
            } catch (Exception e) {
                throw new IllegalStateException("ackSentContaining 构造失败", e);
            }
        }
    }

    static class FakeTiming implements WsBotConnection.Timing {

        volatile long now = 1_000_000;

        final List<Task> tasks = new CopyOnWriteArrayList<>();

        record Task(long at, boolean fixedRate, long period, Runnable runnable, AtomicBoolean cancelled) {
        }

        @Override
        public long nowMillis() {
            return now;
        }

        @Override
        public Cancellable schedule(long delayMillis, Runnable task) {
            AtomicBoolean cancelled = new AtomicBoolean();
            Task t = new Task(now + delayMillis, false, 0, task, cancelled);
            tasks.add(t);
            return () -> cancelled.set(true);
        }

        @Override
        public Cancellable scheduleAtFixedRate(long periodMillis, Runnable task) {
            AtomicBoolean cancelled = new AtomicBoolean();
            tasks.add(new Task(now + periodMillis, true, periodMillis, task, cancelled));
            return () -> cancelled.set(true);
        }

        /** 推进时钟并执行到期任务（一次性任务移除；固定频率任务保留按周期重复） */
        void advance(long millis) {
            now += millis;
            for (Task t : tasks) {
                if (!t.cancelled().get() && t.at() <= now) {
                    tasks.remove(t);
                    if (t.fixedRate()) {
                        tasks.add(new Task(now + t.period(), true, t.period(), t.runnable(), t.cancelled()));
                    }
                    t.runnable().run();
                }
            }
        }

        /** 手动触发全部固定频率任务（心跳用） */
        void runFixedRate() {
            for (Task t : tasks) {
                if (t.fixedRate() && !t.cancelled().get()) {
                    t.runnable().run();
                }
            }
        }

        long pendingOneShots() {
            return tasks.stream().filter(t -> !t.fixedRate() && !t.cancelled().get()).count();
        }
    }

    /** 构建已订阅就绪的连接（订阅 ack 已回） */
    static WsBotConnection subscribedConnection(FakeTransport transport, FakeTiming timing,
                                                WsBotConnection.Callback callback) {
        WsBotConnection connection = newConnection(transport, timing, callback);
        connection.start();
        transport.fireOpen();
        awaitTrue(() -> transport.sentJsonContaining("aibot_subscribe") != null);
        transport.ackSentContaining("aibot_subscribe", 0);
        awaitTrue(connection::isSubscribed);
        transport.sent.clear();
        return connection;
    }

    static WsBotConnection newConnection(FakeTransport transport, FakeTiming timing,
                                         WsBotConnection.Callback callback) {
        return new WsBotConnection("demo", "bot-1", "secret-1", "ws://test",
                () -> transport, timing, callback,
                30_000, 75_000, 1_000, 30_000, 10_000);
    }

    static void awaitTrue(BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        throw new AssertionError("等待条件超时");
    }

    /** 记录型回调（测试断言用） */
    static class RecordingCallback implements WsBotConnection.Callback {

        final List<String> events = new CopyOnWriteArrayList<>();

        final List<WsFrame> messages = new CopyOnWriteArrayList<>();

        final List<WsFrame> miscEvents = new CopyOnWriteArrayList<>();

        final AtomicReference<String> lastDisconnectReason = new AtomicReference<>();

        @Override
        public void onSubscribed() {
            events.add("subscribed");
        }

        @Override
        public void onMessage(WsFrame frame) {
            messages.add(frame);
        }

        @Override
        public void onEvent(WsFrame frame) {
            miscEvents.add(frame);
        }

        @Override
        public void onKicked() {
            events.add("kicked");
        }

        @Override
        public void onDisconnected(String reason) {
            events.add("disconnected");
            lastDisconnectReason.set(reason);
        }
    }
}
