package com.relaygate.archive;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * 归档通道。
 */
public enum ArchiveChannel {

    /** 业务消息（用户消息与机器人回复） */
    MESSAGE("message"),

    /** 系统提示（繁忙/超长等模板文案） */
    SYSTEM("system");

    /** 存储值（ES keyword，小写） */
    private final String code;

    ArchiveChannel(String code) {
        this.code = code;
    }

    /** 小写码值（JSON/ES 一致） */
    @JsonValue
    public String getCode() {
        return code;
    }
}
