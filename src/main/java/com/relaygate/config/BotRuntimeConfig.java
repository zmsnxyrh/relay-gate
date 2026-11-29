package com.relaygate.config;

import java.util.Map;
import java.util.Set;

/**
 * bot 运行时配置（凭证已解密的内存视图；来源 PG bot_config 或种子 yaml）。
 * record 保证不可变，供 BotConfigRegistry 整体替换刷新。
 */
public record BotRuntimeConfig(

        /** 机器人唯一标识（路由命名空间） */
        String botKey,

        /** 协议类型 */
        BotType type,

        /** 企业 CorpID（自建应用 receiveid 校验用） */
        String corpId,

        /** 自建应用 agentId */
        String agentId,

        /** 自建应用 secret（明文，仅内存） */
        String secret,

        /** 回调验签 token（明文，仅内存） */
        String token,

        /** 回调加解密 EncodingAESKey（明文，仅内存） */
        String aesKey,

        /** 接入模式（仅智能机器人适用） */
        ConnectionMode connectionMode,

        /** 长连接 BotID（longconn 模式） */
        String wsBotId,

        /** 长连接专用 Secret（明文，仅内存；longconn 模式） */
        String wsSecret,

        /** agent 内网地址 */
        String agentBaseUrl,

        /** 调用 agent 的 API key */
        String agentApiKey,

        /** 消息类型白名单 */
        Set<String> allowedMsgTypes,

        /** 是否启用流式回复（仅智能机器人有效） */
        boolean streaming,

        /** 推送用 webhook 地址 */
        String webhookUrl,

        /** chatId→webhookUrl 映射（push webhook 通道寻址） */
        Map<String, String> chatTargets,

        /** per-bot 提示文案覆盖 */
        Map<String, String> prompts,

        /** 是否启用 */
        boolean enabled
) {
}
