package com.relaygate.longconn;

import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.stream.StreamSessionManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * 长连接出站门面（send 通道 WS 适配）：供 sender 域按 botKey 寻址出站——
 * 本 Pod 持连直发 / 查 lease 持有者供 peer 转发。send 语义（索引/墓碑/一次性/错误码）语义不变。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LongConnResponder {

    private final WsConnectionRegistry connectionRegistry;
    private final StringRedisTemplate redisTemplate;
    /** 流式推送清单（send 定稿气泡后注销，防其后补发空内容终帧） */
    private final StreamPusher streamPusher;
    /** 流式会话状态（send 定稿后置收口标记） */
    private final StreamSessionManager streamSessionManager;
    /** 逐帧出站审计 */
    private final StreamFrameAudit streamFrameAudit;

    /** 本 Pod 是否持有该 bot 的就绪长连接 */
    public boolean holdsConnection(String botKey) {
        return connectionRegistry.holds(botKey);
    }

    /**
     * 经 WS 回复文本消息（aibot_respond_msg，req_id 透传）。
     * 未持连即失败（调用方走 peer 转发或 503）。
     */
    public CompletableFuture<WsFrame.Ack> respondText(String botKey, String reqId, String content) {
        return connectionRegistry.get(botKey)
                .map(connection -> connection.send(reqId, WsFrames.respondText(reqId, content)))
                .orElseGet(() -> CompletableFuture.failedFuture(
                        new RelayException(ErrorCode.WS_UNAVAILABLE, "本 Pod 不持有 " + botKey + " 的连接")));
    }

    /**
     * 经 WS 回复流式帧（aibot_respond_msg msgtype=stream）——send 路径对入站气泡流的收尾拍
     * 。
     * streamId 须复用入站首帧的流 id（=messageId）：平台把已可见的气泡编辑为最终回答；
     * 新建 id 会在群里多出一条孤立消息。未持连即失败（调用方走 peer 转发或 503）。
     *
     * @param botKey   bot 标识（寻址连接）
     * @param reqId    入站帧 req_id（透传）
     * @param streamId 气泡流 id（=messageId，不得新建）
     * @param content  本拍内容
     * @param finish   是否收尾
     * @return 平台 ack
     */
    public CompletableFuture<WsFrame.Ack> respondStream(String botKey, String reqId, String streamId,
                                                         String content, boolean finish) {
        return connectionRegistry.get(botKey)
                .map(connection -> {
                    // 逐帧出站审计：仅实际发起的出站记录（未持连走 orElseGet，无帧）
                    long sentAt = System.currentTimeMillis();
                    int deltaBytes = StreamFrameAudit.utf8Length(content);
                    CompletableFuture<WsFrame.Ack> future =
                            connection.send(reqId, WsFrames.respondStream(reqId, streamId, content, finish));
                    future.whenComplete((ack, err) -> streamFrameAudit.record(botKey, streamId, reqId,
                            StreamFrameAudit.TYPE_SEND_FINISH, deltaBytes, null, null,
                            err == null && ack != null && ack.ok(),
                            System.currentTimeMillis() - sentAt,
                            err == null && ack != null && ack.ok() ? null : StreamFrameAudit.errText(ack, err), 0));
                    return future;
                })
                .orElseGet(() -> CompletableFuture.failedFuture(
                        new RelayException(ErrorCode.WS_UNAVAILABLE, "本 Pod 不持有 " + botKey + " 的连接")));
    }

    /**
     * send 定稿气泡后的收口（stream 终帧经平台 ack 成功后调用）：气泡内容已由 send 终帧定稿——
     * 先出推送清单，再把会话置「已收尾且已证实收口」；否则 StreamPusher 会在空闲收尾（~120s）后对同一气泡
     * 补发一帧空内容终帧（打在已定稿的回答上，平台对它的处理未证实），并多记一条空内容的流式收尾归档。
     * 恒不抛（best-effort）。
     *
     * @param messageId 投递ID（会话键 = 气泡流 id）
     * @param content   send 全文（与气泡终态一致）
     */
    public void closeStream(String messageId, String content) {
        streamPusher.unregister(messageId);
        streamSessionManager.closeBySend(messageId, content);
    }

    /** 当前 lease 持有者 instanceId（Redis 异常返回 null） */
    public String ownerInstanceId(String botKey) {
        try {
            return redisTemplate.opsForValue().get(RedisKeys.wsLeader(botKey));
        } catch (Exception e) {
            log.warn("lease 持有者查询失败 botKey={}: {}", botKey, e.getMessage());
            return null;
        }
    }
}
