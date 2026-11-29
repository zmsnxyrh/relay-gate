package com.relaygate.longconn;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import lombok.extern.slf4j.Slf4j;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * per-bot 长连接状态机：订阅 / 心跳（cmd=ping 应用层帧）/ 指数退避重连 / 发送串行化 / ack 匹配。
 *
 * <p>并发模型：生命周期转换统一持 lifecycleLock；JDK WebSocket 禁并发 send——出站帧一律经
 * 单 writer 虚拟线程串行发出；ack 以 req_id 匹配 pending future（超时即失败，不重发——
 * 上层按「写出失败不消耗凭据」语义决定重试）。主动关闭（让主/配置下线/disconnected_event 被踢）不重连。</p>
 */
@Slf4j
public class WsBotConnection {

    /** 连接状态 */
    public enum State {IDLE, CONNECTING, SUBSCRIBED, RECONNECT_WAIT, SHUTDOWN}

    /** 出站队列条目（POISON 停 writer） */
    private record Outgoing(String reqId, String json) {

        static final Outgoing POISON = new Outgoing(null, null);
    }

    /** 连接事件回调（由 LongConnManager 实现） */
    public interface Callback {

        /** 订阅成功（连接就绪，可收发） */
        void onSubscribed();

        /** 消息回调帧（aibot_msg_callback） */
        void onMessage(WsFrame frame);

        /** 事件回调帧（非 disconnected_event） */
        void onEvent(WsFrame frame);

        /** 被新连接踢掉（disconnected_event）：须立即让主（停推送/停续期） */
        void onKicked();

        /** 非预期断连（随后按退避自动重连） */
        void onDisconnected(String reason);
    }

    /** 定时接缝（单测注入 fake；生产 SystemTiming） */
    public interface Timing {

        long nowMillis();

        Cancellable schedule(long delayMillis, Runnable task);

        Cancellable scheduleAtFixedRate(long periodMillis, Runnable task);

        interface Cancellable {
            void cancel();
        }
    }

    private final String botKey;
    private final String botId;
    private final String secret;
    private final URI uri;
    private final WsTransport.Factory transportFactory;
    private final Timing timing;
    private final Callback callback;
    private final long heartbeatIntervalMillis;
    private final long heartbeatDeadMillis;
    private final long reconnectBaseMillis;
    private final long reconnectMaxMillis;
    private final long requestTimeoutMillis;

    private final Object lifecycleLock = new Object();
    private volatile State state = State.IDLE;
    private volatile boolean purposeful = false;
    private volatile WsTransport transport;
    private volatile long lastAckAt;

    /** 失联起算时刻 */
    private volatile long unhealthySinceMillis;
    private int reconnectAttempt = 0;

    private final Map<String, CompletableFuture<WsFrame.Ack>> pendingAcks = new ConcurrentHashMap<>();
    private final LinkedBlockingQueue<Outgoing> outbox = new LinkedBlockingQueue<>();
    private final AtomicLong sentFrames = new AtomicLong();
    private Thread writerThread;
    private Timing.Cancellable heartbeatTask;
    private Timing.Cancellable reconnectTask;

    /** 入站文本分片聚合（传输回调按序单线程调用，无竞争） */
    private final StringBuilder textBuffer = new StringBuilder();

    public WsBotConnection(String botKey, String botId, String secret, String wsUrl,
                           WsTransport.Factory transportFactory, Timing timing, Callback callback,
                           long heartbeatIntervalMillis, long heartbeatDeadMillis,
                           long reconnectBaseMillis, long reconnectMaxMillis, long requestTimeoutMillis) {
        this.botKey = botKey;
        this.botId = botId;
        this.secret = secret;
        this.uri = URI.create(wsUrl);
        this.transportFactory = transportFactory;
        this.timing = timing;
        this.callback = callback;
        this.heartbeatIntervalMillis = heartbeatIntervalMillis;
        this.heartbeatDeadMillis = heartbeatDeadMillis;
        this.reconnectBaseMillis = reconnectBaseMillis;
        this.reconnectMaxMillis = reconnectMaxMillis;
        this.requestTimeoutMillis = requestTimeoutMillis;
    }

    /** 当前状态 */
    public State state() {
        return state;
    }

    /** 是否就绪（可收发） */
    public boolean isSubscribed() {
        return state == State.SUBSCRIBED;
    }

    /** 已发出帧数（指标/观测） */
    public long sentFrames() {
        return sentFrames.get();
    }

    /** 持主健康度：WS 断开且重连失败持续的毫秒数 */
    public long unhealthyForMillis() {
        long since = unhealthySinceMillis;
        return since == 0 ? 0 : Math.max(0, timing.nowMillis() - since);
    }

    /** 启动连接 */
    public void start() {
        synchronized (lifecycleLock) {
            if (state == State.SHUTDOWN) {
                // 失主 shutdown 后 writer 已退/计时已清/传输已关，等价 IDLE 起点；直接重启。
                // 复位清空出站队列：防让主时未发出的陈旧帧窜入新连接
                // （陈旧 reqId 无 ack 匹配、流式全量语义下重复推送危害小但可防；含残留 poison）
                outbox.clear();
                state = State.IDLE;
            } else if (state != State.IDLE) {
                return;
            }
            purposeful = false;
            startWriter();
            doConnect();
        }
    }

    /** 主动关闭（让主/配置下线）：停心跳、失败在途、断连，不再重连 */
    public void shutdown() {
        synchronized (lifecycleLock) {
            if (state == State.SHUTDOWN) {
                return;
            }
            purposeful = true;
            state = State.SHUTDOWN;
            unhealthySinceMillis = 0;
            cancelTimerTasks();
            failAllPending("连接已关闭（botKey=" + botKey + "）");
            closeTransport();
        }
        offerPoison();
    }

    /**
     * 发送指令帧并等待平台 ack（errcode 响应帧）。
     * 未就绪/发送失败/超时 → future 异常完成（WS_UNAVAILABLE），凭据不消耗。
     */
    public CompletableFuture<WsFrame.Ack> send(String reqId, String json) {
        if (state != State.SUBSCRIBED) {
            return CompletableFuture.failedFuture(
                    new RelayException(ErrorCode.WS_UNAVAILABLE, "长连接未就绪 botKey=" + botKey));
        }
        CompletableFuture<WsFrame.Ack> future = new CompletableFuture<WsFrame.Ack>()
                .orTimeout(requestTimeoutMillis, TimeUnit.MILLISECONDS);
        pendingAcks.put(reqId, future);
        future.whenComplete((a, e) -> pendingAcks.remove(reqId));
        if (!outbox.offer(new Outgoing(reqId, json))) {
            pendingAcks.remove(reqId);
            return CompletableFuture.failedFuture(
                    new RelayException(ErrorCode.WS_UNAVAILABLE, "出站队列已满 botKey=" + botKey));
        }
        return future;
    }

    // ------------------------------------------------------------------
    // 生命周期（均持 lifecycleLock）
    // ------------------------------------------------------------------

    private void doConnect() {
        state = State.CONNECTING;
        WsTransport next = transportFactory.create();
        transport = next;
        next.connect(uri, new TransportListener())
                .whenComplete((v, err) -> {
                    if (err != null) {
                        transportLost("建连失败: " + err.getMessage());
                    }
                });
    }

    private void onTransportOpen() {
        synchronized (lifecycleLock) {
            if (purposeful || state != State.CONNECTING) {
                closeTransport();
                return;
            }
            String reqId = WsFrames.newReqId();
            CompletableFuture<WsFrame.Ack> future = new CompletableFuture<WsFrame.Ack>()
                    .orTimeout(requestTimeoutMillis, TimeUnit.MILLISECONDS);
            pendingAcks.put(reqId, future);
            future.whenComplete((ack, err) -> pendingAcks.remove(reqId));
            future.whenComplete(this::handleSubscribeResult);
            outbox.offer(new Outgoing(reqId, WsFrames.subscribe(botId, secret, reqId)));
        }
    }

    private void handleSubscribeResult(WsFrame.Ack ack, Throwable err) {
        synchronized (lifecycleLock) {
            if (purposeful) {
                return;
            }
            if (err != null) {
                transportLost("订阅无响应: " + err.getMessage());
                return;
            }
            if (ack == null || !ack.ok()) {
                // 订阅被拒/errcode 非零：同样走退避（订阅有频率保护，绝不重锤）
                transportLost("订阅被拒 errcode=" + (ack == null ? "?" : ack.errcode())
                        + " errmsg=" + (ack == null ? "?" : ack.errmsg()));
                return;
            }
            state = State.SUBSCRIBED;
            reconnectAttempt = 0;
            unhealthySinceMillis = 0;
            lastAckAt = timing.nowMillis();
            cancelHeartbeat();
            heartbeatTask = timing.scheduleAtFixedRate(heartbeatIntervalMillis, this::heartbeatTick);
            log.info("长连接订阅成功 botKey={} attempt-reset", botKey);
        }
        callback.onSubscribed();
    }

    private void transportLost(String reason) {
        synchronized (lifecycleLock) {
            if (purposeful || state == State.SHUTDOWN) {
                state = State.SHUTDOWN;
                return;
            }
            state = State.RECONNECT_WAIT;
            if (unhealthySinceMillis == 0) {
                unhealthySinceMillis = timing.nowMillis();   // 失联起算
            }
            cancelTimerTasks();
            failAllPending(reason);
            closeTransport();
            // 指数退避：base<<attempt，封顶 max
            int shift = Math.min(reconnectAttempt, 6);
            long delay = Math.min(reconnectMaxMillis, reconnectBaseMillis << shift);
            reconnectAttempt++;
            log.warn("长连接断开 botKey={} reason={}，{}ms 后第 {} 次重连", botKey, reason, delay, reconnectAttempt);
            reconnectTask = timing.schedule(delay, () -> {
                synchronized (lifecycleLock) {
                    if (!purposeful && state == State.RECONNECT_WAIT) {
                        doConnect();
                    }
                }
            });
        }
        callback.onDisconnected(reason);
    }

    /** disconnected_event：新连接已接管本 bot——立即停推停连，不再重连 */
    private void kicked() {
        synchronized (lifecycleLock) {
            purposeful = true;
            state = State.SHUTDOWN;
            unhealthySinceMillis = 0;
            cancelTimerTasks();
            failAllPending("被新连接踢掉（disconnected_event）");
            closeTransport();
        }
        offerPoison();
        log.warn("长连接被踢 botKey={}（新连接已订阅，本实例让主）", botKey);
        callback.onKicked();
    }

    // ------------------------------------------------------------------
    // 心跳与入站分发
    // ------------------------------------------------------------------

    private void heartbeatTick() {
        if (state != State.SUBSCRIBED) {
            return;
        }
        long now = timing.nowMillis();
        if (now - lastAckAt > heartbeatDeadMillis) {
            transportLost("心跳超时（" + heartbeatDeadMillis + "ms 无任何入站帧）");
            return;
        }
        String reqId = WsFrames.newReqId();
        CompletableFuture<WsFrame.Ack> future = new CompletableFuture<WsFrame.Ack>()
                .orTimeout(requestTimeoutMillis, TimeUnit.MILLISECONDS);
        pendingAcks.put(reqId, future);
        future.whenComplete((a, e) -> pendingAcks.remove(reqId));
        // 心跳不等待 ack（活性由 lastAckAt 统一判定）
        outbox.offer(new Outgoing(reqId, WsFrames.ping(reqId)));
    }

    private void handleInbound(WsFrame frame) {
        lastAckAt = timing.nowMillis();
        if (frame.isAck()) {
            CompletableFuture<WsFrame.Ack> future = frame.reqId() == null ? null : pendingAcks.remove(frame.reqId());
            if (future != null) {
                future.complete(WsFrame.Ack.of(frame));
            }
            return;
        }
        String cmd = frame.cmd() == null ? "" : frame.cmd();
        switch (cmd) {
            case WsFrames.CMD_MSG_CALLBACK -> callback.onMessage(frame);
            case WsFrames.CMD_EVENT_CALLBACK -> {
                if (WsFrames.EVENT_DISCONNECTED.equals(WsFrames.eventType(frame))) {
                    kicked();
                } else {
                    callback.onEvent(frame);
                }
            }
            default -> log.debug("忽略未知长连接帧 botKey={} cmd={}", botKey, cmd);
        }
    }

    private final class TransportListener implements WsTransport.Listener {

        @Override
        public void onOpen() {
            onTransportOpen();
        }

        @Override
        public void onText(String fragment, boolean last) {
            textBuffer.append(fragment);
            if (!last) {
                return;
            }
            String json = textBuffer.toString();
            textBuffer.setLength(0);
            try {
                handleInbound(WsFrames.parse(json));
            } catch (Exception e) {
                log.warn("长连接帧处理异常 botKey={}: {}", botKey, e.getMessage());
            }
        }

        @Override
        public void onClose(int code, String reason) {
            transportLost("连接关闭 code=" + code + " reason=" + reason);
        }

        @Override
        public void onError(Throwable t) {
            transportLost("传输异常: " + t.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // writer / 清理
    // ------------------------------------------------------------------

    private void startWriter() {
        writerThread = Thread.ofVirtual().name("ws-writer-" + botKey).start(() -> {
            while (true) {
                try {
                    Outgoing outgoing = outbox.take();
                    if (outgoing == Outgoing.POISON) {
                        return;
                    }
                    WsTransport current = transport;
                    if (current == null) {
                        failPending(outgoing.reqId(), "传输不存在");
                        continue;
                    }
                    try {
                        // join 串行化：上一帧发送完成前不取下一帧（JDK 禁并发 send）
                        current.sendText(outgoing.json(), true).join();
                        sentFrames.incrementAndGet();
                    } catch (Throwable t) {
                        failPending(outgoing.reqId(), "发送失败: " + t.getMessage());
                        transportLost("发送失败: " + t.getMessage());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
    }

    private void offerPoison() {
        outbox.offer(Outgoing.POISON);
    }

    private void failPending(String reqId, String reason) {
        if (reqId == null) {
            return;
        }
        CompletableFuture<WsFrame.Ack> future = pendingAcks.remove(reqId);
        if (future != null) {
            future.completeExceptionally(new RelayException(ErrorCode.WS_UNAVAILABLE, reason));
        }
    }

    private void failAllPending(String reason) {
        for (Map.Entry<String, CompletableFuture<WsFrame.Ack>> e : pendingAcks.entrySet()) {
            pendingAcks.remove(e.getKey());
            e.getValue().completeExceptionally(
                    new RelayException(ErrorCode.WS_UNAVAILABLE, reason + "（在途请求失败）"));
        }
    }

    private void cancelTimerTasks() {
        cancelHeartbeat();
        if (reconnectTask != null) {
            reconnectTask.cancel();
            reconnectTask = null;
        }
    }

    private void cancelHeartbeat() {
        if (heartbeatTask != null) {
            heartbeatTask.cancel();
            heartbeatTask = null;
        }
    }

    private void closeTransport() {
        WsTransport current = transport;
        transport = null;
        if (current != null) {
            current.close();
        }
    }
}
