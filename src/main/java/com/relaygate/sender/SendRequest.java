package com.relaygate.sender;

import jakarta.validation.constraints.NotBlank;

/**
 * 一次性回复请求（POST /api/v1/send）。
 */
public record SendRequest(

        /** 投递ID（寻址凭据） */
        @NotBlank(message = "messageId 必填") String messageId,

        /** 回复消息类型（text 等） */
        @NotBlank(message = "msgType 必填") String msgType,

        /** 回复内容 */
        @NotBlank(message = "content 必填") String content
) {
}
