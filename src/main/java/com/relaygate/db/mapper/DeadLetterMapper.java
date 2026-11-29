package com.relaygate.db.mapper;

import com.relaygate.db.entity.DeadLetterEntity;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * dead_letter 表 Mapper（SQL 见 resources/mapper/DeadLetterMapper.xml）。
 */
@Mapper
public interface DeadLetterMapper {

    /**
     * 归档一条死信：ON CONFLICT (msg_id) DO NOTHING，搬运幂等。
     *
     * @param entity 死信行
     * @return 实际插入行数（0 = 已存在，视为搬运成功）
     */
    int insertOnConflictIgnore(DeadLetterEntity entity);

    /**
     * 回炉（v2.22 裁定一 A）：msg_id 已存在且行 status=replayed（重放后再失败）时翻回 pending
     * 并回写最新失败信息。WHERE 守卫保证只翻真烧行——新失败（行不存在）走 INSERT、崩溃窗重复
     * 搬运（行本就 pending）零命中，ON CONFLICT DO NOTHING 幂等原语义不动。
     *
     * @param entity 死信行（取 msgId/status/failReason/retryCount；status 应为 PENDING 枚举码值）
     * @return 更新行数（0 = 行非 replayed 或不存在，视为归档成功）
     */
    int requeueIfReplayed(DeadLetterEntity entity);

    /**
     * 条件计数（admin 分页 total）。
     *
     * @param botKey bot 过滤（null 不过滤）
     * @param status 状态过滤（null 不过滤）
     * @return 行数
     */
    long countBy(@Param("botKey") String botKey, @Param("status") String status);

    /**
     * 分页查询（排序列白名单在 XML <choose> 硬枚举，禁任意列拼接）。
     *
     * @param botKey  bot 过滤（null 不过滤）
     * @param status  状态过滤（null 不过滤）
     * @param orderBy 白名单排序列（id / created_at）
     * @param limit   页大小
     * @param offset  偏移
     * @return 死信行列表
     */
    List<DeadLetterEntity> selectPage(@Param("botKey") String botKey, @Param("status") String status,
                                      @Param("orderBy") String orderBy, @Param("limit") int limit,
                                      @Param("offset") long offset);

    /**
     * 查待重放行（admin 重放：按 id 升序限条数；botKey 过滤下推 SQL，limit 语义不失真）。
     *
     * @param status 状态码值
     * @param botKey bot 过滤（null 不过滤）
     * @param limit  最多取回条数
     * @return 死信行列表
     */
    List<DeadLetterEntity> selectByStatus(@Param("status") String status,
                                          @Param("botKey") String botKey,
                                          @Param("limit") int limit);

    /**
     * 标记已重放。
     *
     * @param id         死信主键
     * @param replayedAt 重放时间
     * @return 更新行数
     */
    int markReplayed(@Param("id") long id, @Param("replayedAt") java.time.OffsetDateTime replayedAt);
}
