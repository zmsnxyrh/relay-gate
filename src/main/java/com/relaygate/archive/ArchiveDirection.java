package com.relaygate.archive;

import com.fasterxml.jackson.annotation.JsonValue;

/**
 * 归档方向。
 *
 * <p>枚举序列化为小写（Grafana 面板 Lucene 查询 {@code direction:in} 依赖此值，实施方案 1.1）。</p>
 */
public enum ArchiveDirection {

    /** 用户 → 机器人（入站消息与拦截） */
    IN("in"),

    /** 机器人 → 用户（回复/推送/系统提示） */
    OUT("out");

    /** 存储值（ES keyword / Grafana 查询口径） */
    private final String code;

    ArchiveDirection(String code) {
        this.code = code;
    }

    /** 小写码值（JSON/ES 一致） */
    @JsonValue
    public String getCode() {
        return code;
    }
}
