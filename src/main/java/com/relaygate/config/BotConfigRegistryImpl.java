package com.relaygate.config;

import com.relaygate.common.exception.RelayException;
import com.relaygate.db.BotConfigStore;
import com.relaygate.db.crypto.CredentialCipher;
import com.relaygate.db.entity.BotConfigEntity;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * 配置注册中心实现：PG 真身 + 30s 刷新 + 种子兜底。
 *
 * <p>DB 故障不降级消息收发：刷新失败沿用旧缓存；冷启动即失败则以种子 yaml 构建（凭证同构密文，
 * 主密钥解密后验签可用）。凭证解密失败的行跳过并告警，不影响其他 bot。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BotConfigRegistryImpl implements BotConfigRegistry {

    /** 种子/兜底配置（yaml 绑定） */
    private final RelayProperties relayProperties;

    /** bot_config 存取 */
    private final BotConfigStore botConfigStore;

    /** 凭证加解密（密文前缀判定，明文直通本地联调） */
    private final CredentialCipher credentialCipher;

    /** 运行时缓存（整体替换，读无锁） */
    private volatile Map<String, BotRuntimeConfig> cache = Map.of();

    @PostConstruct
    void init() {
        if (!refreshNow() || cache.isEmpty()) {
            // DB 不可达或空表未播种成功：回落种子（空种子则保持空缓存，仅记日志）
            loadSeedsIntoCache();
        }
    }

    /** 30s 刷新 */
    @Scheduled(fixedDelayString = "${relay.config.refresh-interval-ms:30000}",
            scheduler = SchedulingDomains.HOUSEKEEPING)
    void scheduledRefresh() {
        ScheduledTaskPulse.mark(ScheduledTaskPulse.CONFIG_REFRESH);
        refreshNow();
    }

    @Override
    public Optional<BotRuntimeConfig> getBot(String botKey) {
        return Optional.ofNullable(cache.get(botKey));
    }

    @Override
    public Collection<BotRuntimeConfig> enabledBots() {
        return cache.values().stream().filter(BotRuntimeConfig::enabled).collect(Collectors.toList());
    }

    @Override
    public boolean refreshNow() {
        try {
            List<BotConfigEntity> rows = botConfigStore.loadAll();
            if (rows.isEmpty() && seedFromYaml()) {
                rows = botConfigStore.loadAll();
            }
            Map<String, BotRuntimeConfig> next = new LinkedHashMap<>();
            for (BotConfigEntity row : rows) {
                BotRuntimeConfig runtime = toRuntime(row);
                if (runtime != null) {
                    next.put(runtime.botKey(), runtime);
                }
            }
            cache = Map.copyOf(next);
            return true;
        } catch (RelayException e) {
            // PG_UNAVAILABLE：沿用旧缓存，消息收发不受影响，指标+告警在 metrics 域统一接
            log.warn("bot 配置刷新失败，沿用旧缓存: {}", e.getMessage());
            return false;
        }
    }

    /** 表空且 yaml 有种子时播种（幂等，冲突忽略） */
    private boolean seedFromYaml() {
        List<BotConfigEntity> seeds = seedsFromYaml();
        if (seeds.isEmpty()) {
            return false;
        }
        int inserted = botConfigStore.seed(seeds);
        log.info("bot_config 空表播种完成，插入 {} 行（种子 {} 行）", inserted, seeds.size());
        return true;
    }

    /** 种子 yaml → 缓存（DB 冷启动失败的兜底路径） */
    private void loadSeedsIntoCache() {
        Map<String, BotRuntimeConfig> next = new LinkedHashMap<>();
        for (BotConfigEntity seed : seedsFromYaml()) {
            BotRuntimeConfig runtime = toRuntime(seed);
            if (runtime != null) {
                next.put(runtime.botKey(), runtime);
            }
        }
        cache = Map.copyOf(next);
        log.warn("bot 配置回落种子 yaml，共 {} 个 bot", next.size());
    }

    /** 种子行转换（yaml Bot → Entity，凭证字段原样透传：密文与 DB 同构） */
    private List<BotConfigEntity> seedsFromYaml() {
        List<BotConfigEntity> seeds = new ArrayList<>();
        for (RelayProperties.Bot bot : relayProperties.getBots()) {
            if (bot.getBotKey() == null || bot.getBotKey().isBlank() || bot.getType() == null) {
                log.warn("跳过非法种子 bot（缺 botKey/type）: {}", bot.getBotKey());
                continue;
            }
            BotConfigEntity entity = new BotConfigEntity();
            entity.setBotKey(bot.getBotKey());
            entity.setType(bot.getType().getCode());
            entity.setCorpId(bot.getCorpId());
            entity.setAgentId(bot.getAgentId());
            entity.setSecretCipher(bot.getSecret());
            entity.setTokenCipher(bot.getToken());
            entity.setAesKeyCipher(bot.getAesKey());
            entity.setConnectionMode(bot.getConnectionMode() == null
                    ? ConnectionMode.WEBHOOK.getCode() : bot.getConnectionMode().getCode());
            entity.setWsBotId(bot.getWsBotId());
            entity.setWsSecretCipher(bot.getWsSecret());
            entity.setAgentBaseUrl(bot.getAgentBaseUrl());
            entity.setAgentApiKeyCipher(bot.getAgentApiKey());
            entity.setAllowedMsgTypes(String.join(",", bot.getAllowedMsgTypes()));
            entity.setStreaming(bot.isStreaming());
            entity.setWebhookUrl(bot.getWebhookUrl());
            entity.setChatTargets(bot.getChatTargets());
            entity.setPrompts(bot.getPrompts());
            entity.setEnabled(true);
            seeds.add(entity);
        }
        return seeds;
    }

    /** Entity → 运行时配置（凭证解密；非法/解密失败行跳过） */
    private BotRuntimeConfig toRuntime(BotConfigEntity entity) {
        try {
            Map<String, String> prompts = entity.getPrompts() == null ? Map.of() : entity.getPrompts();
            Map<String, String> chatTargets = entity.getChatTargets() == null ? Map.of() : entity.getChatTargets();
            Set<String> msgTypes = new TreeSet<>();
            if (entity.getAllowedMsgTypes() != null && !entity.getAllowedMsgTypes().isBlank()) {
                for (String t : entity.getAllowedMsgTypes().split(",")) {
                    if (!t.isBlank()) {
                        msgTypes.add(t.trim());
                    }
                }
            }
            return new BotRuntimeConfig(
                    entity.getBotKey(),
                    BotType.fromCode(entity.getType()),
                    entity.getCorpId(),
                    entity.getAgentId(),
                    credentialCipher.decrypt(entity.getSecretCipher()),
                    credentialCipher.decrypt(entity.getTokenCipher()),
                    credentialCipher.decrypt(entity.getAesKeyCipher()),
                    ConnectionMode.fromCode(entity.getConnectionMode()),
                    entity.getWsBotId(),
                    credentialCipher.decrypt(entity.getWsSecretCipher()),
                    entity.getAgentBaseUrl(),
                    credentialCipher.decrypt(entity.getAgentApiKeyCipher()),
                    msgTypes,
                    Boolean.TRUE.equals(entity.getStreaming()),
                    entity.getWebhookUrl(),
                    chatTargets,
                    prompts,
                    !Boolean.FALSE.equals(entity.getEnabled()));
        } catch (RelayException | IllegalArgumentException e) {
            log.error("bot 配置行解析失败，跳过 botKey={}: {}", entity.getBotKey(), e.getMessage());
            return null;
        }
    }
}
