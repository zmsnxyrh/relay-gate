package com.relaygate.admin;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.db.BotConfigStore;
import com.relaygate.db.crypto.CredentialCipher;
import com.relaygate.db.entity.BotConfigEntity;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * admin POST /bot upsert 单测（纯 JUnit）：longconn 配置落库字段转换/凭证加密、
 * 空 connectionMode 回落 webhook、白名单外 type 拒绝、token 校验。
 */
@ExtendWith(MockitoExtension.class)
class AdminControllerUpsertBotTest {

    /** 测试主密钥（32 字节 Base64） */
    private static final String MASTER_KEY =
            java.util.Base64.getEncoder().encodeToString(new byte[32]);

    @Mock
    private BotConfigStore botConfigStore;

    @Mock
    private BotConfigRegistry botConfigRegistry;

    private AdminController controller;

    @BeforeEach
    void setUp() {
        controller = new AdminController(
                null, null, null, botConfigRegistry, botConfigStore,
                new CredentialCipher(MASTER_KEY),
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()),
                new AdminGuard("ops-token", new AuditLogger(true)));
    }

    @Test
    void longconnBotUpsertEncryptsCredentialsAndRefreshes() {
        when(botConfigRegistry.refreshNow()).thenReturn(true);
        var response = controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                "demo-longconn", "smart", "ww_demo", null,
                null, "plain-token", null,
                "longconn", "ws-bot-1", "plain-ws-secret",
                "http://127.0.0.1:9001", "plain-agent-key",
                null, true, true));
        assertTrue((Boolean) response.getBody().get("ok"));
        assertEquals("demo-longconn", response.getBody().get("botKey"));

        ArgumentCaptor<BotConfigEntity> captor = ArgumentCaptor.forClass(BotConfigEntity.class);
        verify(botConfigStore).upsert(captor.capture());
        BotConfigEntity saved = captor.getValue();
        assertEquals("smart", saved.getType());
        assertEquals("longconn", saved.getConnectionMode());
        assertEquals("ws-bot-1", saved.getWsBotId());
        // 凭证明文 → enc:v1: 密文
        assertTrue(saved.getTokenCipher().startsWith("enc:v1:"));
        assertTrue(saved.getWsSecretCipher().startsWith("enc:v1:"));
        assertTrue(saved.getAgentApiKeyCipher().startsWith("enc:v1:"));
        // 空凭证 → null（SQL COALESCE 沿用旧密文）
        assertEquals(null, saved.getSecretCipher());
        assertTrue(saved.getEnabled());
        assertEquals("text", saved.getAllowedMsgTypes());
    }

    @Test
    void blankConnectionModeFallsBackToWebhook() {
        // 存量 bot（旧密文在）：baseUrl 非空 + api-key 空串=沿用旧密文，放行
        when(botConfigStore.findAgentApiKeyCipher("demo-smart")).thenReturn("enc:v1:old");
        controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                "demo-smart", "smart", null, null, null, null, null,
                "", null, null, "http://127.0.0.1:9001", null,
                null, null, null));
        ArgumentCaptor<BotConfigEntity> captor = ArgumentCaptor.forClass(BotConfigEntity.class);
        verify(botConfigStore).upsert(captor.capture());
        assertEquals("webhook", captor.getValue().getConnectionMode());
        assertTrue(captor.getValue().getEnabled());
    }

    @Test
    void unknownTypeRejected() {
        RelayException e = assertThrows(RelayException.class, () ->
                controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                        "bad-bot", "ftp", null, null, null, null, null,
                        null, null, null, null, null, null, null, null)));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }

    @Test
    void appTypeWithLongconnModeRejected() {
        // v2.9  加固：长连接仅智能机器人适用（决策 #14）——非法组合入口拒绝
        RelayException e = assertThrows(RelayException.class, () ->
                controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                        "bad-app", "app", "ww_demo", null, "s", null, null,
                        "longconn", "ws-bot", "secret", null, null, null, null, null)));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }

    @Test
    void wrongAdminTokenRejected() {
        RelayException e = assertThrows(RelayException.class, () ->
                controller.upsertBot("wrong", new AdminController.BotUpsertRequest(
                        "demo-longconn", "smart", null, null, null, null, null,
                        null, null, null, null, null, null, null, null)));
        assertEquals(ErrorCode.UNAUTHORIZED, e.getErrorCode());
    }

    //
    // ---- P4 ②（2026-11-24）：空 agentApiKey fail-closed ----
    //

    @Test
    void newBotWithBaseUrlAndBlankApiKeyRejected() {
        // P4 实测事故：新建 bot 传空 api-key → 密文为空 → 投递 401 无限重试堆积
        when(botConfigStore.findAgentApiKeyCipher("bench-broken")).thenReturn(null);
        RelayException e = assertThrows(RelayException.class, () ->
                controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                        "bench-broken", "smart", null, null, null, null, null,
                        "webhook", null, null, "http://127.0.0.1:9001", null,
                        null, null, null)));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
        verify(botConfigStore, never()).upsert(any(BotConfigEntity.class));
    }

    @Test
    void existingBotWithEmptyStoredCipherAlsoRejected() {
        // 存量 bot 但旧密文本就为空（历史脏数据）：同样 fail-closed，不留「空=沿用空」的后门
        when(botConfigStore.findAgentApiKeyCipher("bench-empty")).thenReturn("");
        RelayException e = assertThrows(RelayException.class, () ->
                controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                        "bench-empty", "smart", null, null, null, null, null,
                        null, null, null, "http://127.0.0.1:9001", "  ",
                        null, null, null)));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }

    @Test
    void botWithoutBaseUrlSkipsApiKeyCheck() {
        // 纯回调 bot（无 agent 投递）不需要 api-key：校验不得误伤
        controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                "callback-only", "smart", null, null, null, null, null,
                null, null, null, null, null, null, null, null));
        verify(botConfigStore, never()).findAgentApiKeyCipher(anyString());
        verify(botConfigStore).upsert(any(BotConfigEntity.class));
    }

    @Test
    void upsertResultCarriesCipherForDecrypt() {
        // 密文可被同一主密钥解回（写读对称，E2E 起 relay 后 LongConnManager 要用它建连）
        when(botConfigRegistry.refreshNow()).thenReturn(true);
        controller.upsertBot("ops-token", new AdminController.BotUpsertRequest(
                "demo-longconn", "smart", null, null,
                null, null, null,
                "longconn", "ws-bot-1", "topsecret",
                null, null, null, null, null));
        ArgumentCaptor<BotConfigEntity> captor = ArgumentCaptor.forClass(BotConfigEntity.class);
        verify(botConfigStore).upsert(captor.capture());
        String plain = new CredentialCipher(MASTER_KEY).decrypt(captor.getValue().getWsSecretCipher());
        assertEquals("topsecret", plain);
        assertNotNull(plain);
    }
}
