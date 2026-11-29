package com.relaygate.queue;

import com.relaygate.core.model.UnifiedMessage;

/**
 * 入队接口：XADD 主队列（正常）/ WAL（降级或高水位分流），调用方以成功返回为 ACK 判据。
 */
public interface MessageProducer {

    /**
     * 入队（XADD 成功或 WAL fsync 完成才返回；两者皆失败抛 RelayException）。
     *
     * @param message 归一化消息
     * @return 入队结果（viaWal=true 表示走了 WAL 降级路径）
     * @throws com.relaygate.common.exception.RelayException WAL_WRITE_FAILED：Redis 与 WAL 均不可写
     */
    EnqueueResult enqueue(UnifiedMessage message);

    /**
     * 入队结果。
     *
     * @param viaWal 是否经 WAL 降级
     * @param seq    同秒次级排序键（XADD entry id 或 "wal:文件序号:行号"）
     */
    record EnqueueResult(boolean viaWal, String seq) {
    }
}
