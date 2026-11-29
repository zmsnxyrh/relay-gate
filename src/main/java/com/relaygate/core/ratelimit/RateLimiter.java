package com.relaygate.core.ratelimit;

/**
 * 四级限流接口：漏斗全过返回 allowed；任一层超限返回该层级。
 */
public interface RateLimiter {

    /**
     * 尝试获取放行（依次检查 全局 → bot → chat(群聊) → user）。
     *
     * @param botKey 机器人标识
     * @param chatId 群 ID（单聊传空串/null：跳过 chat 层）
     * @param userId 用户 ID
     * @return 超限层级（allowed=true 时为 null）
     */
    AcquireResult tryAcquire(String botKey, String chatId, String userId);

    /**
     * 获取结果。
     *
     * @param allowed       是否全层放行
     * @param exceededLayer 首个超限层级（allowed=true 时为 null）
     */
    record AcquireResult(boolean allowed, RateLevel exceededLayer) {

        /** 放行 */
        public static AcquireResult pass() {
            return new AcquireResult(true, null);
        }

        /** 在某层被拦 */
        public static AcquireResult blocked(RateLevel layer) {
            return new AcquireResult(false, layer);
        }
    }
}
