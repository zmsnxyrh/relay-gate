package com.relaygate.db.mapper;

import com.relaygate.db.entity.BotConfigEntity;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * bot_config 表 Mapper（SQL 见 resources/mapper/BotConfigMapper.xml）。
 */
@Mapper
public interface BotConfigMapper {

    /**
     * 查全部配置（含禁用的，启用过滤在服务层；刷新线程低频调用）。
     *
     * @return 全部 bot 配置行
     */
    List<BotConfigEntity> selectAll();

    /**
     * 行数统计（表空判断，用于种子播种决策）。
     *
     * @return 行数
     */
    long countAll();

    /**
     * 种子导入：ON CONFLICT (bot_key) DO NOTHING，幂等。
     *
     * @param seeds 种子行（凭证字段与 DB 同构密文）
     * @return 实际插入行数
     */
    int insertOnConflictIgnore(@Param("seeds") List<BotConfigEntity> seeds);

    /**
     * upsert 单行（admin 写入路径，v2.5）：冲突时全列更新，凭证空值保留旧密文（COALESCE）。
     *
     * @param bot 配置行（凭证字段应为密文或 null=沿用旧值）
     * @return 实际写入行数（1）
     */
    int upsert(BotConfigEntity bot);

    /**
     * 查指定 bot 的 agent api-key 密文（P4 ② fail-closed 校验：区分「新建无旧密文」
     * 与「存量沿用」；显式单列）。
     *
     * @param botKey 机器人标识
     * @return 密文；bot 不存在或列为空返回 null
     */
    String selectAgentApiKeyCipher(@Param("botKey") String botKey);
}
