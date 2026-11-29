package com.relaygate.wal;

import com.relaygate.core.model.UnifiedMessage;

/**
 * WAL 行条目（JSONL 一行）：行号（重放次级排序键）+ 消息本体。
 */
public record WalEntry(

        /** 全局递增行号（降级路径 seq 来源） */
        long line,

        /** 归一化消息（恒存全量含 raw） */
        UnifiedMessage message
) {
}
