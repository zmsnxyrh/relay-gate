package com.relaygate.audit;

/**
 * 审计动作类型（AuditEvent.action 的码值；禁裸字符串）。
 */
public enum AuditAction {

    /** 收到回调（解密成功进入分流） */
    RECEIVE("receive"),

    /** 管道拦截（reason 见 InterceptReason） */
    INTERCEPT("intercept"),

    /** 入队成功并 ACK（终态：XADD 或 WAL fsync 完成） */
    ACK("ack"),

    /** 降级切换（进出降级模式） */
    DEGRADE("degrade"),

    /** WAL 追加/重放 */
    WAL_APPEND("wal_append"),

    WAL_REPLAY("wal_replay"),

    /** 投递 agent 结果 */
    DELIVER("deliver"),

    /** 进死信（重试耗尽） */
    DEAD_LETTER("dead_letter"),

    /** 死信归档/重放 */
    ARCHIVE("archive"),

    REPLAY("replay"),

    /** 回复/推送通道行为 */
    SEND("send"),

    PUSH("push"),

    STREAM_APPEND("stream_append"),

    STREAM_PULL("stream_pull"),

    /** 事件分流忽略（撤回/编辑等白名单外事件） */
    IGNORED_EVENT("ignored_event"),

    /** 鉴权失败 */
    AUTH_FAIL("auth_fail"),

    /** bot 配置写入（admin upsert） */
    BOT_UPSERT("bot_upsert"),

    /** 长连接选主切换（result: acquired/lost/kicked/frozen/released） */
    WS_LEADER("ws_leader"),

    /** 长连接事件与出站行为（disconnected_event/enter_chat/推帧结果） */
    WS_EVENT("ws_event"),

    /** 流式帧逐帧出站记录 */
    WS_STREAM_FRAME("ws_stream_frame");

    /** 存储码值 */
    private final String code;

    AuditAction(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
