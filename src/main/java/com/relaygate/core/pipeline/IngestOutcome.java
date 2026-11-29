package com.relaygate.core.pipeline;

import com.relaygate.core.ratelimit.RateLevel;

/**
 * 管道处理结果：accepted=true 时 messageId/seq/viaWal 有效；
 * accepted=false 时 reason/rateLevel/prompt（有提示文案的场景）有效。
 */
public record IngestOutcome(

        /** 是否通过校验并入队 */
        boolean accepted,

        /** 拦截原因（accepted=true 时为 null） */
        InterceptReason reason,

        /** 限流超限层级（仅 RATE_LIMITED 时有效） */
        RateLevel rateLevel,

        /** 提示文案（超长/繁忙；静默拦截为 null） */
        String prompt,

        /** 投递ID（accepted 时有效） */
        String messageId,

        /** 同秒次级排序键（accepted 时有效：entry id 或 WAL 行号） */
        String seq,

        /** 是否经 WAL 降级入队 */
        boolean viaWal
) {

    /** 构造放行结果 */
    public static IngestOutcome accepted(String messageId, String seq, boolean viaWal) {
        return new IngestOutcome(true, null, null, null, messageId, seq, viaWal);
    }

    /** 构造拦截结果 */
    public static IngestOutcome intercepted(InterceptReason reason, RateLevel rateLevel, String prompt) {
        return new IngestOutcome(false, reason, rateLevel, prompt, null, null, false);
    }
}
