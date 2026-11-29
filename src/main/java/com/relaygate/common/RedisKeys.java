package com.relaygate.common;

/**
 * Redis key 常量与构造。
 */
public final class RedisKeys {

    /** key 前缀 */
    private static final String PREFIX = "relay:";

    private RedisKeys() {
    }

    /** 主队列：relay:stream:{botKey}:main（MAXLEN ~10万纯理论兜底，高水位提前停写） */
    public static String mainStream(String botKey) {
        return PREFIX + "stream:" + botKey + ":main";
    }

    /** 死信队列：relay:stream:{botKey}:dead（无 MAXLEN，长度告警兜底） */
    public static String deadStream(String botKey) {
        return PREFIX + "stream:" + botKey + ":dead";
    }

    /** 入站去重键：relay:dedup:{botKey}:{msgid}（入队成功后置位，TTL 10min） */
    public static String dedup(String botKey, String msgId) {
        return PREFIX + "dedup:" + botKey + ":" + msgId;
    }

    /** 重放防双投标记：relay:delivered:{botKey}:{msgid}（XADD 成功后置位，TTL 10min） */
    public static String delivered(String botKey, String msgId) {
        return PREFIX + "delivered:" + botKey + ":" + msgId;
    }

    /** 限流令牌桶（跨 bot 全局层）：relay:rl:global:all（不含 botKey——全局层语义是服务总流量单桶，
     *  键带 botKey 会退化成 per-bot ×N，全局上限失效） */
    public static String rateLimitGlobal() {
        return PREFIX + "rl:global:all";
    }

    /** 限流令牌桶：relay:rl:{botKey}:{level}:{key}（TTL 2min；bot/chat/user 层） */
    public static String rateLimit(String botKey, String level, String key) {
        return PREFIX + "rl:" + botKey + ":" + level + ":" + key;
    }

    /** access_token 缓存：relay:token:{botKey}（SETNX 抢刷新，TTL ~2h） */
    public static String accessToken(String botKey) {
        return PREFIX + "token:" + botKey;
    }

    /** access_token 刷新锁：relay:token:{botKey}:lock */
    public static String accessTokenLock(String botKey) {
        return PREFIX + "token:" + botKey + ":lock";
    }

    /** 投递ID → 回复寻址信息：relay:msgid:{messageId}（TTL 1h，一次性） */
    public static String messageId(String messageId) {
        return PREFIX + "msgid:" + messageId;
    }

    /** 投递ID 已用墓碑：relay:msgid:{messageId}:used（区分「已用/过期」错误码） */
    public static String messageIdUsed(String messageId) {
        return PREFIX + "msgid:" + messageId + ":used";
    }

    /** 流式会话：relay:ss:{messageId}（TTL 1h + 空闲自动 finish） */
    public static String streamSession(String messageId) {
        return PREFIX + "ss:" + messageId;
    }

    /** 高水位探测键：relay:hwm:{botKey}（per-bot 分流状态，进程内为主、此键仅观测） */
    public static String highWatermark(String botKey) {
        return PREFIX + "hwm:" + botKey;
    }

    /** 长连接选主 lease：relay:wsleader:{botKey}（值=instanceId） */
    public static String wsLeader(String botKey) {
        return PREFIX + "wsleader:" + botKey;
    }
}
