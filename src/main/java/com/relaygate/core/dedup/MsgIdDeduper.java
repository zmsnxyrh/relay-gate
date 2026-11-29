package com.relaygate.core.dedup;

/**
 * msgid 入站去重接口。
 */
public interface MsgIdDeduper {

    /**
     * 是否重复（键含 botKey 命名空间）。
     *
     * @param botKey 机器人标识
     * @param msgId  企微原始 msgid
     * @return true = 已处理过（拦截）；Redis 故障 fail-open 返回 false
     */
    boolean isDuplicate(String botKey, String msgId);

    /**
     * 置位去重键（入队成功——XADD 或 WAL fsync 完成后调用；TTL 10min；
     * 置位失败仅记日志，不阻塞 ACK，并发窗口由 agent 幂等兜底）。
     *
     * @param botKey 机器人标识
     * @param msgId  企微原始 msgid
     */
    void markProcessed(String botKey, String msgId);
}
