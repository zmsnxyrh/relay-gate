package com.relaygate.core.pipeline;

/**
 * 管道拦截原因（各拦截点就地写审计的 reason 码值）。
 */
public enum InterceptReason {

    /** 防重放窗口外（timestamp 超出 ±5min） */
    ANTI_REPLAY("anti_replay"),

    /** msgid 去重命中（静默） */
    DUPLICATED("duplicated"),

    /** 类型白名单外（静默，多媒体 v1 不放行） */
    TYPE_FILTERED("type_filtered"),

    /** 消息体超长（回提示） */
    SIZE_EXCEEDED("size_exceeded"),

    /** 四级限流超限（回提示） */
    RATE_LIMITED("rate_limited");

    /** 审计/指标码值 */
    private final String code;

    InterceptReason(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
