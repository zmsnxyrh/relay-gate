package com.relaygate.archive;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * 归档捕获点。
 *
 * <p>前五值为入站（含 4 类拦截），后四值为出站。</p>
 */
public enum ArchiveCapturePoint {

    /** 入·入队成功（XADD / WAL fsync 后） */
    ENQUEUED("enqueued"),

    /** 入·限流拦截 */
    REJECTED_RATE_LIMIT("rejected_rate_limit"),

    /** 入·超长拦截 */
    REJECTED_OVERSIZE("rejected_oversize"),

    /** 入·消息类型白名单外拦截 */
    REJECTED_TYPE("rejected_type"),

    /** 入·防重放窗口外拦截 */
    REJECTED_REPLAY("rejected_replay"),

    /** 出·流式收尾（正常/空闲/10min 强制/降级繁忙终帧，拼接后完整内容） */
    REPLY_STREAM_FINISH("reply_stream_finish"),

    /** 出·一次性回复成功（webhook response_url 代发 / longconn WS 直发） */
    REPLY_SEND("reply_send"),

    /** 出·主动推送成功（webhook / appchat） */
    REPLY_PUSH("reply_push"),

    /** 出·系统提示（繁忙/超长等模板文案，channel=system） */
    SYSTEM_PROMPT("system_prompt");

    /** 存储值（ES keyword，snake_case） */
    private final String code;

    ArchiveCapturePoint(String code) {
        this.code = code;
    }

    /** snake_case 码值（JSON/ES 一致） */
    @JsonValue
    public String getCode() {
        return code;
    }
}
