package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.RedisKeys;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 投递ID 寻址索引：relay:msgid:{messageId} → {botKey, responseUrl, reqId, chatId, userId}。
 * webhook bot TTL 1h（随 response_url）；longconn bot（reqId 非空）TTL 24h 对齐平台回复窗，
 * 条目同步存 reqId/会话寻址（send 经 WS aibot_respond_msg 直发用）。
 * response_url 不外传 agent；XADD 成功后写入（WAL 路径由重放补写）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MessageIdIndex {

    /** webhook 寻址条目 TTL（response_url 1 小时有效，同步口径） */
    static final Duration INDEX_TTL = Duration.ofHours(1);

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 全局配置（longconn TTL） */
    private final RelayProperties relayProperties;

    /**
     * 写入索引（best-effort：失败仅记日志，不影响 ACK——send 侧会得到「过期/未知」错误码）。
     *
     * @param message 入队成功的消息（reqId 非空即 longconn：条目含 reqId/chatId/userId，TTL 24h）
     */
    public void store(UnifiedMessage message) {
        boolean longconn = message.reqId() != null;
        try {
            Map<String, String> value = new HashMap<>();
            value.put("botKey", message.botKey());
            value.put("responseUrl", message.responseUrl() == null ? "" : message.responseUrl());
            value.put("mode", longconn ? "longconn" : "webhook");
            if (longconn) {
                value.put("reqId", message.reqId());
                value.put("chatId", message.chatId() == null ? "" : message.chatId());
                value.put("userId", message.userId() == null ? "" : message.userId());
            }
            Duration ttl = longconn
                    ? Duration.ofHours(relayProperties.getLongconn().getIndexTtlHours())
                    : INDEX_TTL;
            redisTemplate.opsForValue().set(RedisKeys.messageId(message.messageId()),
                    MAPPER.writeValueAsString(value), ttl);
        } catch (Exception e) {
            log.warn("投递ID索引写入失败（不影响 ACK）messageId={}: {}", message.messageId(), e.getMessage());
        }
    }

    /**
     * 批量读索引：multiGet + 解析 botKey/reqId/chatId/userId。
     * 缺失键（TTL 过/best-effort 写失败）不在结果；解析失败键以 null 值放入（调用方记日志——
     * 索引写失败会话无法认领的唯一认领侧可见性）。
     */
    public Map<String, AdoptInfo> loadBatch(List<String> messageIds) {
        Map<String, AdoptInfo> out = new HashMap<>();
        if (messageIds == null || messageIds.isEmpty()) {
            return out;
        }
        try {
            List<String> keys = messageIds.stream().map(RedisKeys::messageId).toList();
            List<String> values = redisTemplate.opsForValue().multiGet(keys);
            for (int i = 0; i < messageIds.size(); i++) {
                String raw = values == null ? null : values.get(i);
                if (raw == null) {
                    continue;
                }
                try {
                    var root = MAPPER.readTree(raw);
                    out.put(messageIds.get(i), new AdoptInfo(
                            root.path("botKey").asText(""), root.path("reqId").asText(""),
                            root.path("chatId").asText(""), root.path("userId").asText("")));
                } catch (Exception e) {
                    out.put(messageIds.get(i), null);
                }
            }
        } catch (Exception e) {
            log.warn("索引批量读失败（认领放弃本轮）: {}", e.getMessage());
        }
        return out;
    }

    /**
     * 索引视图（v2.9 认领 / v2.7 归档元数据）。
     *
     * @param botKey 归属 bot
     * @param reqId  长连接会话寻址（webhook 会话为空串——按 botKey 归属自然排除）
     * @param chatId 会话 ID（longconn 索引携带；webhook 空串）
     * @param userId 用户 ID（同上）
     */
    public record AdoptInfo(String botKey, String reqId, String chatId, String userId) {

        /** 认领口径便捷构造（chatId/userId 留空） */
        public AdoptInfo(String botKey, String reqId) {
            this(botKey, reqId, "", "");
        }
    }
}
