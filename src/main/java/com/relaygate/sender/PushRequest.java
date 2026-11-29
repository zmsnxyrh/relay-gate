package com.relaygate.sender;

import jakarta.validation.constraints.NotBlank;

/**
 * 主动推送请求（POST /api/v1/push）。
 * v1 口径：webhook 仅内部群；app 仅群聊 appchat/send（单聊 message/send 列为后续）。
 */
public record PushRequest(

        /** 目标 bot（推送凭证归属） */
        @NotBlank(message = "botKey 必填") String botKey,

        /** 目标群 chatId */
        @NotBlank(message = "targetChat 必填") String targetChat,

        /** 消息类型（text 等） */
        @NotBlank(message = "msgType 必填") String msgType,

        /** 推送内容 */
        @NotBlank(message = "content 必填") String content,

        /** 通道码值（webhook / app） */
        @NotBlank(message = "channel 必填") String channel
) {
}
