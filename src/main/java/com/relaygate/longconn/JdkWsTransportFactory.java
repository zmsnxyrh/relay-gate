package com.relaygate.longconn;

import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * JDK 内置 WebSocket 传输实现。
 * 共享单例 HttpClient（NIO selector 复用，个位数连接规模）；每连接一个 transport 实例。
 */
@Component
public class JdkWsTransportFactory implements WsTransport.Factory {

    /** 共享客户端（连接数少，无需按连接隔离） */
    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    /** 建连超时 */
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);

    @Override
    public WsTransport create() {
        return new JdkWsTransport();
    }

    static final class JdkWsTransport implements WsTransport {

        private volatile WebSocket webSocket;

        private JdkWsTransport() {
        }

        @Override
        public CompletableFuture<Void> connect(URI uri, Listener listener) {
            // 注意：webSocket 字段在 JdkListener.onOpen 里赋值（入参即就绪实例）——
            // buildAsync().thenAccept 赋值与 onOpen 回调的相对顺序 JDK 不保证，
            // 若 onOpen 先行，订阅帧发送时字段仍为 null 会误报「尚未建立」（实测竞态）
            return CLIENT.newWebSocketBuilder()
                    .connectTimeout(CONNECT_TIMEOUT)
                    .buildAsync(uri, new JdkListener(listener, this))
                    .thenApply(ws -> (Void) null);
        }

        @Override
        public CompletableFuture<Void> sendText(String text, boolean last) {
            WebSocket ws = webSocket;
            if (ws == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("长连接尚未建立，发送被拒"));
            }
            // JDK sendText 返回 CF<WebSocket>，统一映射为 CF<Void>
            return ws.sendText(text, last).thenApply(w -> (Void) null);
        }

        @Override
        public void close() {
            WebSocket ws = webSocket;
            if (ws != null) {
                // 正常关闭码 1000；发送 close 帧后 JDK 完成 closing handshake
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "relay shutdown")
                        .exceptionally(e -> null);
            }
        }

        /** JDK Listener 适配：透传分片，ping 显式回 pong（不依赖实现自动应答） */
        private record JdkListener(Listener delegate, JdkWsTransport owner) implements WebSocket.Listener {

            @Override
            public void onOpen(WebSocket webSocket) {
                owner.webSocket = webSocket;   // 先就绪再通知上层（防订阅首帧发送竞态）
                delegate.onOpen();
                webSocket.request(1);
            }

            @Override
            public CompletableFuture<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                delegate.onText(String.valueOf(data), last);
                webSocket.request(1);
                return null;
            }

            @Override
            public CompletableFuture<?> onPing(WebSocket webSocket, java.nio.ByteBuffer message) {
                // 传输层 ping 显式回 pong（JDK 不保证自动应答）
                webSocket.sendPong(message).exceptionally(e -> null);
                webSocket.request(1);
                return null;
            }

            @Override
            public CompletableFuture<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                delegate.onClose(statusCode, reason);
                return null;
            }

            @Override
            public void onError(WebSocket webSocket, Throwable error) {
                delegate.onError(error);
            }
        }
    }
}
