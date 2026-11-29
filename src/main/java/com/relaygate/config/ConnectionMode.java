package com.relaygate.config;

/**
 * 智能机器人接入模式。两模式企微侧互斥（后台切换配置即令另一模式失效）。
 */
public enum ConnectionMode {

    /** URL 回调（公网 HTTPS + JSON/AES/SHA1，存量行为） */
    WEBHOOK("webhook"),

    /** 长连接（出站 wss + 明文 JSON 帧） */
    LONGCONN("longconn");

    /** 存储码值（bot_config.connection_mode / yaml 种子同构） */
    private final String code;

    ConnectionMode(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    /** 码值解析（空/未知回落 WEBHOOK，存量行为不变） */
    public static ConnectionMode fromCode(String code) {
        for (ConnectionMode m : values()) {
            if (m.code.equalsIgnoreCase(code)) {
                return m;
            }
        }
        return WEBHOOK;
    }
}
