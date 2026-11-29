package com.relaygate.audit;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * 审计事件（AuditLogger 序列化为单行 JSON 写独立文件；relay 记全量的唯一持久留痕）。
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class AuditEvent {

    /** 事件时间戳（epoch 毫秒） */
    private long ts;

    /** traceId（全链路串联） */
    private String traceId;

    /** 动作类型码值 */
    private String action;

    /** 结果（ok / fail / 枚举码值） */
    private String result;

    /** 所属 bot */
    private String botKey;

    /** 企微原始 msgid */
    private String msgId;

    /** relay 投递ID */
    private String messageId;

    /** 群/会话 ID */
    private String chatId;

    /** 发送用户 ID */
    private String userId;

    /** 拦截/失败原因码值 */
    private String reason;

    /** 触发维度（限流级别/协议类型等） */
    private String level;

    /** 附加上下文（错误详情、目标地址等；内容字段是否脱敏由 AuditLogger 控制） */
    private Map<String, String> context;
}
