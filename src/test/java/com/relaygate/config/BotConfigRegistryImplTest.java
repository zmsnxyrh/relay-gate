package com.relaygate.config;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.db.BotConfigStore;
import com.relaygate.db.crypto.CredentialCipher;
import com.relaygate.db.entity.BotConfigEntity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 配置注册中心单测：DB 读取/空表播种/DB 故障种子兜底/刷新失败沿用旧缓存/坏行跳过（纯 JUnit）。
 */
class BotConfigRegistryImplTest {

    /** 假 store：内存表 + 可切换故障 */
    static class FakeBotConfigStore implements BotConfigStore {
        List<BotConfigEntity> rows = new ArrayList<>();
        boolean fail;

        @Override
        public List<BotConfigEntity> loadAll() {
            if (fail) {
                throw new RelayException(ErrorCode.PG_UNAVAILABLE, "测试注入故障");
            }
            return new ArrayList<>(rows);
        }

        @Override
        public boolean isEmpty() {
            return rows.isEmpty();
        }

        @Override
        public int seed(List<BotConfigEntity> seeds) {
            int inserted = 0;
            for (BotConfigEntity s : seeds) {
                if (rows.stream().noneMatch(r -> r.getBotKey().equals(s.getBotKey()))) {
                    rows.add(s);
                    inserted++;
                }
            }
            return inserted;
        }

        @Override
        public int upsert(BotConfigEntity bot) {
            if (fail) {
                throw new RelayException(ErrorCode.PG_UNAVAILABLE, "测试注入故障");
            }
            for (int i = 0; i < rows.size(); i++) {
                if (rows.get(i).getBotKey().equals(bot.getBotKey())) {
                    rows.set(i, bot);
                    return 1;
                }
            }
            rows.add(bot);
            return 1;
        }

        @Override
        public String findAgentApiKeyCipher(String botKey) {
            if (fail) {
                throw new RelayException(ErrorCode.PG_UNAVAILABLE, "测试注入故障");
            }
            return rows.stream()
                    .filter(r -> r.getBotKey().equals(botKey))
                    .map(BotConfigEntity::getAgentApiKeyCipher)
                    .findFirst().orElse(null);
        }
    }

    /** 测试主密钥 */
    private static final String MASTER_KEY = java.util.Base64.getEncoder().encodeToString(new byte[32]);

    private final FakeBotConfigStore store = new FakeBotConfigStore();
    private final RelayProperties properties = new RelayProperties();
    private final CredentialCipher cipher = new CredentialCipher(MASTER_KEY);

    @BeforeEach
    void setUp() {
        properties.getBots().add(seedBot("demo-smart", BotType.SMART));
    }

    /** 构造 yaml 种子 bot（明文凭证走直通） */
    private RelayProperties.Bot seedBot(String botKey, BotType type) {
        RelayProperties.Bot bot = new RelayProperties.Bot();
        bot.setBotKey(botKey);
        bot.setType(type);
        bot.setCorpId("ww_demo_corp");
        bot.setToken("demo-token");
        bot.setAesKey("0000000000000000000000000000000000000000000");
        bot.setAgentBaseUrl("http://127.0.0.1:9001");
        bot.setAgentApiKey("demo-agent-key");
        return bot;
    }

    /** 构造 DB 行（凭证密文） */
    private BotConfigEntity dbRow(String botKey) {
        BotConfigEntity row = new BotConfigEntity();
        row.setBotKey(botKey);
        row.setType(BotType.APP.getCode());
        row.setCorpId("ww_prod_corp");
        row.setTokenCipher(cipher.encrypt("prod-token"));
        row.setAesKeyCipher(cipher.encrypt("0000000000000000000000000000000000000000000"));
        row.setAgentBaseUrl("http://agent.internal:9000");
        row.setAgentApiKeyCipher(cipher.encrypt("prod-agent-key"));
        row.setAllowedMsgTypes("text,markdown");
        row.setStreaming(false);
        Map<String, String> prompts = new HashMap<>();
        prompts.put("busy", "公司自定义繁忙文案");
        row.setPrompts(prompts);
        row.setEnabled(true);
        return row;
    }

    @Test
    void initLoadsFromDbAndDecryptsCredentials() {
        store.rows.add(dbRow("prod-app"));
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();

        Optional<BotRuntimeConfig> bot = registry.getBot("prod-app");
        assertTrue(bot.isPresent());
        assertEquals(BotType.APP, bot.get().type());
        assertEquals("prod-token", bot.get().token());
        assertEquals("prod-agent-key", bot.get().agentApiKey());
        assertTrue(bot.get().allowedMsgTypes().contains("markdown"));
        assertEquals("公司自定义繁忙文案", bot.get().prompts().get("busy"));
        assertTrue(registry.enabledBots().stream().anyMatch(b -> b.botKey().equals("prod-app")));
    }

    @Test
    void initSeedsEmptyDbFromYamlThenReloads() {
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();
        // 空表 → 播种 → 重新加载，缓存应含种子 bot（DB 为真身路径）
        assertEquals(1, store.rows.size());
        assertTrue(registry.getBot("demo-smart").isPresent());
        assertEquals(BotType.SMART, registry.getBot("demo-smart").get().type());
        assertEquals("demo-token", registry.getBot("demo-smart").get().token());
    }

    @Test
    void initFallsBackToYamlSeedsWhenDbDown() {
        store.fail = true;
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();
        // DB 不可用：种子兜底，验签可用
        assertTrue(registry.getBot("demo-smart").isPresent());
        assertEquals("http://127.0.0.1:9001", registry.getBot("demo-smart").get().agentBaseUrl());
    }

    @Test
    void refreshFailureKeepsOldCache() {
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();
        store.fail = true;
        assertFalse(registry.refreshNow());
        // 沿用旧缓存
        assertTrue(registry.getBot("demo-smart").isPresent());
        // DB 恢复后刷新生效
        store.fail = false;
        store.rows.clear();
        store.rows.add(dbRow("prod-app"));
        assertTrue(registry.refreshNow());
        assertFalse(registry.getBot("demo-smart").isPresent());
        assertTrue(registry.getBot("prod-app").isPresent());
    }

    @Test
    void malformedRowIsSkippedWithoutBreakingOthers() {
        store.rows.add(dbRow("good-app"));
        BotConfigEntity bad = dbRow("bad-app");
        bad.setType("unknown-type");
        store.rows.add(bad);
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();
        assertTrue(registry.getBot("good-app").isPresent());
        assertFalse(registry.getBot("bad-app").isPresent());
    }

    @Test
    void disabledBotNotInEnabledBots() {
        BotConfigEntity row = dbRow("prod-app");
        row.setEnabled(false);
        store.rows.add(row);
        BotConfigRegistryImpl registry = new BotConfigRegistryImpl(properties, store, cipher);
        registry.init();
        assertTrue(registry.getBot("prod-app").isPresent());
        assertTrue(registry.enabledBots().isEmpty());
    }
}
