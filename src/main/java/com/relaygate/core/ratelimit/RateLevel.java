package com.relaygate.core.ratelimit;

/**
 * 限流四级漏斗层级。
 */
public enum RateLevel {

    /** 全局层（跨 bot 总量） */
    GLOBAL("global"),

    /** bot 层（企业维度） */
    BOT("bot"),

    /** 群层（chatId 维度，单聊跳过） */
    CHAT("chat"),

    /** 用户层（userId 维度，键带 botKey 防跨企业撞键） */
    USER("user");

    /** 限流键中的层级码值 */
    private final String code;

    RateLevel(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
