package com.relaygate.db.entity;

import lombok.Data;

import java.time.OffsetDateTime;

/**
 * dead_letter 表实体（死信归档行，payload 为 UnifiedMessage 全文 JSON 字符串）。
 */
@Data
public class DeadLetterEntity {

    /** 主键 */
    private Long id;

    /** 所属 bot（软引用 bot_config.bot_key，无外键约束） */
    private String botKey;

    /** 企微原始 msgid（唯一约束，搬运幂等依据） */
    private String msgId;

    /** relay 投递ID */
    private String messageId;

    /** UnifiedMessage 全文 JSON */
    private String payload;

    /** 最后失败原因 */
    private String failReason;

    /** 已重试次数 */
    private Integer retryCount;

    /** 状态码值（DeadLetterStatus.code：pending/replayed） */
    private String status;

    /** 进入死信时间 */
    private OffsetDateTime createdAt;

    /** 重放时间 */
    private OffsetDateTime replayedAt;
}
