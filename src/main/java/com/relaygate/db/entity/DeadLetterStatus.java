package com.relaygate.db.entity;

/**
 * 死信状态（dead_letter.status 码值；Entity/DTO 赋值必须用本枚举常量，禁魔法值）。
 */
public enum DeadLetterStatus {

    /** 待处理（已归档未重放） */
    PENDING("pending"),

    /** 已重放（重新 XADD 主队列成功） */
    REPLAYED("replayed");

    /** DB 存储码值 */
    private final String code;

    DeadLetterStatus(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
