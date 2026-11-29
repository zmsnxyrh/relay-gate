package com.relaygate.sender;

import jakarta.validation.constraints.NotNull;

/**
 * 流式追加请求（POST /api/v1/stream/{messageId}/append）。
 * agent 处理失败也必须 append 提示 + finish=true。
 */
public record AppendRequest(

        /** 本次增量内容（收尾可为空串） */
        String content,

        /** 是否收尾 */
        @NotNull(message = "finish 必填") Boolean finish
) {
}
