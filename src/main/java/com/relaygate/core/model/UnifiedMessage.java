package com.relaygate.core.model;

import com.relaygate.config.BotType;

/**
 * 归一化统一消息：两种协议回调归一后的投递单元，
 * 随 XADD / WAL / 死信 / agent 投递全链路透传。
 *
 * <p>ts 口径：协议含创建时间字段时（app 回调 CreateTime）必须取
 * 企微侧创建时间（重排基准）；智能机器人协议无时间字段
 * （实抓包定谳），例外取 relay 首次入站时刻。ts 归属由 tsSource 逐条自证（v2.18）。
 * seq 为同秒次级排序键：正常路径 = XADD 返回的 stream entry id，降级路径 = WAL 行号。</p>
 */
public record UnifiedMessage(

        /** 机器人标识（路由命名空间） */
        String botKey,

        /** 协议类型 */
        BotType type,

        /** 企业 CorpID */
        String corpId,

        /** 群聊 ID（单聊为空串） */
        String chatId,

        /** 发送用户 ID */
        String userId,

        /** 消息类型（text 等，白名单过滤前） */
        String msgType,

        /** 消息文本内容 */
        String content,

        /** 企微原始 msgid（agent 幂等键） */
        String msgId,

        /** relay 投递ID（UUID；send/append 唯一寻址凭据 + 流式占位 id） */
        String messageId,

        /** 同秒次级排序键（entry id 或 WAL 行号） */
        String seq,

        /** 一次性回复地址（仅智能机器人；不外传 agent） */
        String responseUrl,

        /** 长连接回调透传 req_id（回复寻址/同回调流式关联；webhook 恒 null） */
        String reqId,

        /** 原文（归一化前的协议原文） */
        String raw,

        /** 企微侧消息创建时间（秒级 epoch；口径见类注释 ts 语义段） */
        long ts,

        /** ts 来源自证标签：wecom=协议创建时间字段提取且解析成功；relay_ingest=relay 首次入站时刻 */
        TsSource tsSource
) {

    /**
     * 旧格式条目兜底：跨版本升级时的存量行（旧 WAL 行 / PG 死信表存量行 /
     * 升级瞬间在途 stream 旧条目）JSON 无 tsSource 字段，反序列化得 null 统一归一为 relay_ingest
     * ——仅影响标签不影响 ts 数值，路径罕见且过渡期自愈（WAL 重放完即删、在途条目按积压深度消化）。
     * 挂 record 级：全部反序列化路径（WalReplayer / 死信 replay / 在途 stream 解析）自动继承。
     */
    public UnifiedMessage {
        if (tsSource == null) {
            tsSource = TsSource.RELAY_INGEST;
        }
    }
}
