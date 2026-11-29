package com.relaygate.archive;

import java.util.List;
import java.util.Map;

/**
 * 归档查询服务。
 */
public interface ArchiveQueryService {

    /**
     * 分页查询归档事件。
     *
     * @param filter 过滤（direction/botKey/chatId/userId 精确 + keyword 全文 + 时间窗）
     * @return 总数 + 事件原文列表（明文——本接口即合规查询口，权限即边界）+ 下一页游标（无更多为 null）
     */
    ArchivePage query(ArchiveQueryFilter filter);

    /**
     * 查询过滤（全部可空；from/to 为 epoch 毫秒）。
     */
    record ArchiveQueryFilter(String direction, String botKey, String chatId, String userId,
                              String keyword, Long fromMillis, Long toMillis,
                              int size, String cursor) {
    }

    /**
     * 查询结果页（items 为 ES _source 原文 Map——字段同 ArchivedEvent）。
     */
    record ArchivePage(long total, List<Map<String, Object>> items, String nextCursor) {
    }
}
