package com.relaygate.db;

import com.relaygate.db.entity.BotConfigEntity;

import java.util.List;

/**
 * bot_config 表存取接口（SQL 见 mapper XML；DB 故障抛 RelayException(PG_UNAVAILABLE)）。
 */
public interface BotConfigStore {

    /**
     * 加载全部配置行。
     *
     * @return 全部行（含禁用）
     * @throws com.relaygate.common.exception.RelayException PG_UNAVAILABLE：DB 不可用
     */
    List<BotConfigEntity> loadAll();

    /**
     * 表是否为空（种子播种决策）。
     *
     * @return true = 空表
     */
    boolean isEmpty();

    /**
     * 播种：表空时导入种子行（ON CONFLICT DO NOTHING 幂等）。
     *
     * @param seeds 种子行
     * @return 实际插入行数
     */
    int seed(List<BotConfigEntity> seeds);

    /**
     * upsert 单行（admin 写入路径，v2.5）：冲突全列更新，凭证空值沿用旧密文。
     *
     * @param bot 配置行（凭证字段为密文）
     * @return 实际写入行数
     */
    int upsert(BotConfigEntity bot);

    /**
     * 查指定 bot 的 agent api-key 密文（P4 ② fail-closed：新建 bot 无旧密文时
     * api-key 必填，缺失即拒——空密文投递不带 api-key 会 401 无限重试堆积）。
     *
     * @param botKey 机器人标识
     * @return 密文；bot 不存在或列为空返回 null
     * @throws com.relaygate.common.exception.RelayException PG_UNAVAILABLE：DB 不可用
     */
    String findAgentApiKeyCipher(String botKey);
}
