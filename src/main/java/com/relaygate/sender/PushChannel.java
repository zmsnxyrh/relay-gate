package com.relaygate.sender;

/**
 * 主动推送通道。
 */
public enum PushChannel {

    /** webhook 型：chat→webhook 映射 POST，内置 20/min 限速，仅内部群 */
    WEBHOOK("webhook"),

    /** app 型：access_token + appchat/send，仅群聊（单聊 message/send 列为后续） */
    APP("app");

    /** 存储码值 */
    private final String code;

    PushChannel(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    /**
     * 由码值解析（大小写不敏感）。
     *
     * @param code 存储码值
     * @return 对应枚举
     * @throws IllegalArgumentException 码值未知
     */
    public static PushChannel fromCode(String code) {
        for (PushChannel c : values()) {
            if (c.code.equalsIgnoreCase(code)) {
                return c;
            }
        }
        throw new IllegalArgumentException("未知 PushChannel 码值: " + code);
    }
}
