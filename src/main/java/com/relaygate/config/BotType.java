package com.relaygate.config;

/**
 * 机器人协议类型。
 * 严禁在业务代码里写裸字符串判断协议，一律引用本枚举。
 */
public enum BotType {

    /** 智能机器人：JSON 回调、stream 占位流式回复、加解密 receiveid 传空字符串 */
    SMART("smart"),

    /** 自建应用：XML 回调、加密 XML 被动回复、加解密校验 CorpID */
    APP("app");

    /** DB bot_config.type 与种子 yaml 的存储码值 */
    private final String code;

    BotType(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    /**
     * 由存储码值解析（DB 行 / yaml 绑定后转换）。
     *
     * @param code 存储码值（smart/app，大小写不敏感）
     * @return 对应枚举
     * @throws IllegalArgumentException 码值未知
     */
    public static BotType fromCode(String code) {
        for (BotType t : values()) {
            if (t.code.equalsIgnoreCase(code)) {
                return t;
            }
        }
        throw new IllegalArgumentException("未知 BotType 码值: " + code);
    }
}
