package com.relaygate.db;

import com.relaygate.db.entity.DeadLetterEntity;
import com.relaygate.db.entity.DeadLetterStatus;

import java.util.List;

/**
 * dead_letter 表存取接口（死信归档/查询/重放标记）。
 */
public interface DeadLetterStore {

    /**
     * 归档一条死信（msgid 冲突忽略，搬运幂等）。
     *
     * @param entity 死信行
     * @return true = 新插入；false = 已存在（同样视为归档成功）
     * @throws com.relaygate.common.exception.RelayException PG_UNAVAILABLE：DB 不可用（死信滞留 stream）
     */
    boolean archive(DeadLetterEntity entity);

    /**
     * 回炉（v2.22 裁定一 A）：重放后再失败的死信行（replayed）翻回 pending 并回写最新失败信息。
     * 行非 replayed（如崩溃窗重复搬运、行本就 pending）零命中，返回 false。
     *
     * @param entity 死信行（取 msgId/status/failReason/retryCount）
     * @return true = 已回炉
     * @throws com.relaygate.common.exception.RelayException PG_UNAVAILABLE：DB 不可用（死信滞留 stream）
     */
    boolean requeueReplayed(DeadLetterEntity entity);

    /**
     * 条件计数。
     *
     * @param botKey bot 过滤（null 不过滤）
     * @param status 状态过滤（null 不过滤）
     * @return 行数
     */
    long count(String botKey, DeadLetterStatus status);

    /**
     * 分页查询。
     *
     * @param botKey  bot 过滤（null 不过滤）
     * @param status  状态过滤（null 不过滤）
     * @param orderBy 排序列（id / created_at，白名单外回落 id）
     * @param page    页码（0 起）
     * @param size    页大小
     * @return 死信行
     */
    List<DeadLetterEntity> page(String botKey, DeadLetterStatus status, String orderBy, int page, int size);

    /**
     * 取待重放行（botKey 过滤下推 SQL）。
     *
     * @param botKey bot 过滤（null 不过滤）
     * @param limit  最多条数
     * @return pending 死信行（id 升序）
     */
    List<DeadLetterEntity> replayable(String botKey, int limit);

    /**
     * 标记已重放。
     *
     * @param id 主键
     * @return true = 标记成功
     */
    boolean markReplayed(long id);
}
