package com.relaygate.longconn;

import java.net.URI;
import java.util.concurrent.CompletableFuture;

/**
 * 传输接缝。
 */
public interface WsTransport {

    /** 发起连接（异步；成功后回调 listener.onOpen） */
    CompletableFuture<Void> connect(URI uri, Listener listener);

    /** 发送文本帧（last=是否末片；JDK 禁并发 send——调用方保证串行） */
    CompletableFuture<Void> sendText(String text, boolean last);

    /** 主动关闭 */
    void close();

    /** 传输层事件回调（实现保证按序单线程调用） */
    interface Listener {

        /** 连接建立 */
        void onOpen();

        /** 文本帧分片（last=末片，调用方自行聚合） */
        void onText(String fragment, boolean last);

        /** 连接关闭 */
        void onClose(int code, String reason);

        /** 传输异常 */
        void onError(Throwable t);
    }

    /** 传输工厂（per-connection 创建） */
    interface Factory {

        WsTransport create();
    }
}
