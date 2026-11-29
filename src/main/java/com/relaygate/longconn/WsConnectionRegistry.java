package com.relaygate.longconn;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本 Pod 已订阅就绪的长连接注册表：LongConnManager 写（订阅成功注册/让主注销），
 * StreamPusher / LongConnResponder / LongConnIngestAdapter 读（出站寻址）。
 * 拆出本类避免 Manager↔Adapter↔Pusher 循环依赖。
 */
@Component
public class WsConnectionRegistry {

    /** botKey → 就绪连接 */
    private final ConcurrentHashMap<String, WsBotConnection> connections = new ConcurrentHashMap<>();

    /** 注册（订阅成功时） */
    public void register(String botKey, WsBotConnection connection) {
        connections.put(botKey, connection);
    }

    /** 注销（断连/让主/下线时） */
    public void unregister(String botKey) {
        connections.remove(botKey);
    }

    /** 本 Pod 是否持有该 bot 的就绪连接 */
    public boolean holds(String botKey) {
        return connections.containsKey(botKey);
    }

    /** 取连接（未持有返回 empty） */
    public Optional<WsBotConnection> get(String botKey) {
        return Optional.ofNullable(connections.get(botKey));
    }

    /** 当前就绪连接快照 */
    public Map<String, WsBotConnection> snapshot() {
        return Map.copyOf(connections);
    }
}
