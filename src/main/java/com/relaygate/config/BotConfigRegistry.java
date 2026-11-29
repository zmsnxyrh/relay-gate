package com.relaygate.config;

import java.util.Collection;
import java.util.Optional;

/**
 * bot 配置注册中心：运行时唯一取用入口。
 * PG 为真身、30s 刷新热生效；DB 不可用沿用旧缓存，冷启动失败回落种子 yaml。
 */
public interface BotConfigRegistry {

    /**
     * 取 bot 运行时配置。
     *
     * @param botKey 机器人标识
     * @return 配置（含禁用行，调用方自行判 enabled）
     */
    Optional<BotRuntimeConfig> getBot(String botKey);

    /**
     * 全部已启用 bot。
     *
     * @return 启用配置集合
     */
    Collection<BotRuntimeConfig> enabledBots();

    /**
     * 立即刷新（定时 30s 之外的主动触发：admin 端点 / 启动期）。
     *
     * @return true = 本次刷新成功（DB 可达）
     */
    boolean refreshNow();
}
