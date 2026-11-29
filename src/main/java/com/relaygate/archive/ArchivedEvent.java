package com.relaygate.archive;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import lombok.Builder;
import lombok.Getter;

/**
 * 归档事件（实施方案 1.1 字段表；JSONL 每行一条 → ES _doc，_id=eventId）。
 *
 * <p>camelCase 与投递体字段口径一致；direction/channel/capturePoint 枚举序列化为小写码值
 * （Grafana 面板 Lucene 查询依赖）；content 为明文全文。</p>
 */
@Getter
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ArchivedEvent {

    /** 幂等键（ULID，即 ES _id；重投无重复文档） */
    private final String eventId;

    /** 方向（in=用户→机器人 / out=机器人→用户） */
    private final ArchiveDirection direction;

    /** 捕获点 */
    private final ArchiveCapturePoint capturePoint;

    /** 通道（message / system） */
    private final ArchiveChannel channel;

    /** 机器人标识 */
    private final String botKey;

    /** 企业 CorpID */
    private final String corpId;

    /** 协议类型码值（smart/app） */
    private final String botType;

    /** 会话 ID（群聊） */
    private final String chatId;

    /** 用户 ID */
    private final String userId;

    /** 企微消息 ID（出站透传原消息的，可追溯回复对象；无则空） */
    private final String msgId;

    /** 投递ID（出站透传原消息的） */
    private final String messageId;

    /** 消息类型（text/markdown…） */
    private final String msgType;

    /** 明文全文（流式方向=拼接后完整内容，严禁逐 delta） */
    private final String content;

    /** 业务时间（epoch 毫秒；入站=企微侧创建时间换算，出站=发送时刻） */
    private final long ts;

    /** relay 捕获时刻（epoch 毫秒） */
    private final long capturedAt;

    /** 结果码（可空：拦截原因/投递结果，排障与合规两用） */
    private final String outcome;
}
