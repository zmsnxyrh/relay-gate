package com.relaygate.db.entity;

import lombok.Data;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * bot_config 表实体（DB 真身，凭证字段为密文；运行时解密视图见 BotRuntimeConfig）。
 */
@Data
public class BotConfigEntity {

    /** 主键 */
    private Long id;

    /** 机器人唯一标识（路由命名空间） */
    private String botKey;

    /** 协议类型码值（BotType.code：smart/app） */
    private String type;

    /** 企业 CorpID（自建应用用） */
    private String corpId;

    /** 自建应用 agentId */
    private String agentId;

    /** 自建应用 secret 密文（enc:v1: 前缀） */
    private String secretCipher;

    /** 回调验签 token 密文 */
    private String tokenCipher;

    /** 回调加解密 EncodingAESKey 密文 */
    private String aesKeyCipher;

    /** 接入模式码值（webhook/longconn，ConnectionMode.code） */
    private String connectionMode;

    /** 长连接 BotID（longconn 模式） */
    private String wsBotId;

    /** 长连接专用 Secret 密文（enc:v1: 前缀） */
    private String wsSecretCipher;

    /** agent 内网地址 */
    private String agentBaseUrl;

    /** 调用 agent 的 API key 密文 */
    private String agentApiKeyCipher;

    /** 消息类型白名单（逗号分隔） */
    private String allowedMsgTypes;

    /** 是否启用流式回复 */
    private Boolean streaming;

    /** 推送用 webhook 地址 */
    private String webhookUrl;

    /** chatId→webhookUrl 映射（push webhook 通道寻址） */
    private Map<String, String> chatTargets;

    /** per-bot 提示文案覆盖（key 见 PromptKey） */
    private Map<String, String> prompts;

    /** 是否启用 */
    private Boolean enabled;

    /** 创建时间 */
    private OffsetDateTime createdAt;

    /** 最后更新时间 */
    private OffsetDateTime updatedAt;
}
