package com.relaygate.admin;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.db.BotConfigStore;
import com.relaygate.db.DeadLetterStore;
import com.relaygate.db.crypto.CredentialCipher;
import com.relaygate.db.entity.BotConfigEntity;
import com.relaygate.db.entity.DeadLetterEntity;
import com.relaygate.db.entity.DeadLetterStatus;
import com.relaygate.common.RedisKeys;
import com.relaygate.queue.RedisMessageProducer;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 运维端点（仅内网 + 独立运维 token；业务方持 per-bot key）：
 * 死信查询/重放（基于 PG）、配置刷新触发。token 由 RELAY_ADMIN_TOKEN 注入，留空则整体拒绝（fail closed）。
 */
@Slf4j
@RestController
@RequestMapping("/admin")
@RequiredArgsConstructor
public class AdminController {

    /** 运维 token 头 */
    static final String ADMIN_HEADER = "X-Admin-Token";

    /** 死信存取 */
    private final DeadLetterStore deadLetterStore;

    /** 入队（重放 XADD） */
    private final RedisMessageProducer producer;

    /** Redis 操作模板（重放 delivered 防双投标记） */
    private final StringRedisTemplate redisTemplate;

    /** 配置注册中心 */
    private final BotConfigRegistry botConfigRegistry;

    /** bot 配置存取（admin upsert 路径） */
    private final BotConfigStore botConfigStore;

    /** 凭证加密 */
    private final CredentialCipher credentialCipher;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** Jackson */
    private static final com.fasterxml.jackson.databind.ObjectMapper MAPPER =
            new com.fasterxml.jackson.databind.ObjectMapper();

    /** 运维 token 校验（v2.7 抽公共 AdminGuard，/admin/archive 复用） */
    private final AdminGuard adminGuard;

    /**
     * 死信分页查询。
     *
     * @param botKey  bot 过滤（可选）
     * @param status  状态过滤（可选：pending/replayed）
     * @param page    页码（0 起）
     * @param size    页大小
     * @param orderBy 排序列（id/created_at，白名单外回落 id）
     * @return {total, items}
     */
    @GetMapping("/deadletter")
    public ResponseEntity<Map<String, Object>> listDeadLetter(
            @RequestHeader(value = ADMIN_HEADER, required = false) String token,
            @RequestParam(required = false) String botKey,
            @RequestParam(required = false) String status,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size,
            @RequestParam(defaultValue = "id") String orderBy) {
        adminGuard.requireAdmin(token);
        DeadLetterStatus statusEnum = status == null || status.isBlank() ? null : parseStatus(status);
        long total = deadLetterStore.count(botKey, statusEnum);
        List<DeadLetterEntity> items = deadLetterStore.page(botKey, statusEnum, orderBy, page, size);
        List<Map<String, Object>> rows = new ArrayList<>();
        for (DeadLetterEntity item : items) {
            Map<String, Object> row = new HashMap<>();
            row.put("id", item.getId());
            row.put("botKey", item.getBotKey());
            row.put("msgId", item.getMsgId());
            row.put("messageId", item.getMessageId());
            row.put("failReason", item.getFailReason());
            row.put("retryCount", item.getRetryCount());
            row.put("status", item.getStatus());
            row.put("createdAt", item.getCreatedAt() == null ? null : item.getCreatedAt().toString());
            rows.add(row);
        }
        return ResponseEntity.ok(Map.of("total", total, "items", rows));
    }

    /**
     * 死信重放：从 PG 取 pending 行重新 XADD 主队列。
     *
     * @param request {botKey?(可选过滤), limit(默认 100)}
     * @return {replayed, skipped}
     */
    @PostMapping("/deadletter/replay")
    public ResponseEntity<Map<String, Object>> replayDeadLetter(
            @RequestHeader(value = ADMIN_HEADER, required = false) String token,
            @Valid @RequestBody ReplayRequest request) {
        adminGuard.requireAdmin(token);
        // botKey 过滤下推 SQL（内存过滤会让 limit 语义失真：取回条数<实际待放条数）
        List<DeadLetterEntity> candidates = deadLetterStore.replayable(request.botKey(), request.limit());
        int replayed = 0;
        int skipped = 0;
        for (DeadLetterEntity dead : candidates) {
            if (producer.isHalted(dead.getBotKey())) {
                skipped++;
                continue;
            }
            UnifiedMessage message = parsePayload(dead);
            if (message == null) {
                log.warn("死信 payload 损坏跳过 id={} msgId={}", dead.getId(), dead.getMsgId());
                skipped++;
                continue;
            }
            // 防双投：与 WalReplayer 同口径查 delivered 标记——覆盖「enqueue 成功、markReplayed 前崩溃」
            // 窗口内的重复重放（最终幂等仍由 agent msgid 兜底）
            String deliveredKey = RedisKeys.delivered(dead.getBotKey(), dead.getMsgId());
            try {
                if (Boolean.TRUE.equals(redisTemplate.hasKey(deliveredKey))) {
                    skipped++;
                    continue;
                }
            } catch (Exception e) {
                // Redis 抖动按未投递处理，重复风险由 agent 幂等兜底
                log.warn("重放 delivered 查询失败（按未投递继续）msgId={}: {}", dead.getMsgId(), e.getMessage());
            }
            producer.enqueue(message);
            try {
                redisTemplate.opsForValue().set(deliveredKey, "1", Duration.ofMinutes(10));
            } catch (Exception e) {
                log.warn("重放 delivered 置位失败（不阻塞）msgId={}: {}", dead.getMsgId(), e.getMessage());
            }
            deadLetterStore.markReplayed(dead.getId());
            metrics.count("relay_replay_total", "botKey", dead.getBotKey());
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.REPLAY.getCode())
                    .result("ok")
                    .botKey(dead.getBotKey())
                    .msgId(dead.getMsgId())
                    .messageId(dead.getMessageId())
                    .build());
            replayed++;
        }
        return ResponseEntity.ok(Map.of("replayed", replayed, "skipped", skipped));
    }

    /**
     * 配置刷新触发（30s 定时之外的主动入口）。
     */
    @PostMapping("/config/refresh")
    public ResponseEntity<Map<String, Object>> refreshConfig(
            @RequestHeader(value = ADMIN_HEADER, required = false) String token) {
        adminGuard.requireAdmin(token);
        boolean ok = botConfigRegistry.refreshNow();
        return ResponseEntity.ok(Map.of("refreshed", ok));
    }

    /**
     * bot 配置 upsert（admin 写入路径）：凭证字段收明文、
     * 加密后落库（空值沿用旧密文，SQL COALESCE 语义）；写入后即时刷新注册中心热生效
     * 。
     *
     * @param request bot 配置（botKey/type 必填；connectionMode 空=webhook）
     * @return {ok, botKey, refreshed}
     */
    @PostMapping("/bot")
    public ResponseEntity<Map<String, Object>> upsertBot(
            @RequestHeader(value = ADMIN_HEADER, required = false) String token,
            @Valid @RequestBody BotUpsertRequest request) {
        adminGuard.requireAdmin(token);
        BotType botType = parseBotType(request.type());
        ConnectionMode connectionMode = parseConnectionMode(request.connectionMode());
        // v2.9  加固：长连接仅智能机器人适用（决策 #14）——非法组合入口拒绝
        if (botType == BotType.APP && connectionMode == ConnectionMode.LONGCONN) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "自建应用不支持长连接模式（仅智能机器人，决策 #14）");
        }
        // P4 ② fail-closed（2026-11-24）：配了 agentBaseUrl 的 bot 若无任何可用密文
        // （新建无旧密文可沿用，或存量密文本就为空）则拒绝——空密文投递不带 api-key →
        // 下游 401 → 无限重试堆积（P4 实测单 bot 堆 79,808 条、16 条死信，拖垮聚合投递测量）；
        // 「空串=沿用旧值」的部分更新语义仅对已有密文的存量 bot 生效
        if (request.agentBaseUrl() != null && !request.agentBaseUrl().isBlank()
                && (request.agentApiKey() == null || request.agentApiKey().isBlank())) {
            String oldCipher = botConfigStore.findAgentApiKeyCipher(request.botKey());
            if (oldCipher == null || oldCipher.isBlank()) {
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.BOT_UPSERT.getCode())
                        .result("rejected")
                        .botKey(request.botKey())
                        .context(Map.of("reason", "agent_api_key_missing"))
                        .build());
                throw new RelayException(ErrorCode.BAD_REQUEST,
                        "agentBaseUrl 非空但缺少 agentApiKey（且无旧密文可沿用）——"
                                + "空密文将导致投递 401 无限重试，请补全后重试（P4 ②）");
            }
        }
        BotConfigEntity entity = new BotConfigEntity();
        entity.setBotKey(request.botKey());
        entity.setType(botType.getCode());
        entity.setCorpId(orEmpty(request.corpId()));
        entity.setAgentId(request.agentId());
        entity.setSecretCipher(credentialCipher.encryptIfPlain(request.secret()));
        entity.setTokenCipher(credentialCipher.encryptIfPlain(request.token()));
        entity.setAesKeyCipher(credentialCipher.encryptIfPlain(request.aesKey()));
        entity.setConnectionMode(connectionMode.getCode());
        entity.setWsBotId(orEmpty(request.wsBotId()));
        entity.setWsSecretCipher(credentialCipher.encryptIfPlain(request.wsSecret()));
        entity.setAgentBaseUrl(orEmpty(request.agentBaseUrl()));
        entity.setAgentApiKeyCipher(credentialCipher.encryptIfPlain(request.agentApiKey()));
        entity.setAllowedMsgTypes(request.allowedMsgTypes() == null || request.allowedMsgTypes().isBlank()
                ? "text" : request.allowedMsgTypes());
        entity.setStreaming(Boolean.TRUE.equals(request.streaming()));
        entity.setEnabled(request.enabled() == null || request.enabled());
        botConfigStore.upsert(entity);
        boolean refreshed = botConfigRegistry.refreshNow();
        metrics.count("relay_bot_upsert_total", "botKey", request.botKey());
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.BOT_UPSERT.getCode())
                .result("ok")
                .botKey(request.botKey())
                .context(Map.of("connectionMode", entity.getConnectionMode()))
                .build());
        return ResponseEntity.ok(Map.of("ok", true, "botKey", request.botKey(), "refreshed", refreshed));
    }

    /** 类型码值解析（白名单外拒绝） */
    private static BotType parseBotType(String code) {
        for (BotType type : BotType.values()) {
            if (type.getCode().equalsIgnoreCase(code == null ? "" : code.trim())) {
                return type;
            }
        }
        throw new RelayException(ErrorCode.BAD_REQUEST, "未知 bot type: " + code);
    }

    /** 接入模式码值解析（空回落 webhook） */
    private static ConnectionMode parseConnectionMode(String code) {
        if (code == null || code.isBlank()) {
            return ConnectionMode.WEBHOOK;
        }
        for (ConnectionMode mode : ConnectionMode.values()) {
            if (mode.getCode().equalsIgnoreCase(code.trim())) {
                return mode;
            }
        }
        throw new RelayException(ErrorCode.BAD_REQUEST, "未知 connectionMode: " + code);
    }

    /** null → 空串（非凭证列统一口径） */
    private static String orEmpty(String value) {
        return value == null ? "" : value;
    }

    private static DeadLetterStatus parseStatus(String code) {
        try {
            return DeadLetterStatus.valueOf(code.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "未知 status: " + code);
        }
    }

    private static UnifiedMessage parsePayload(DeadLetterEntity dead) {
        try {
            return MAPPER.readValue(dead.getPayload(), UnifiedMessage.class);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * bot 配置写入请求体：凭证字段（secret/token/aesKey/wsSecret/agentApiKey）收明文，
     * 空串=沿用旧密文（部分更新语义）；其余列全量覆盖。
     */
    public record BotUpsertRequest(

            /** 机器人唯一标识 */
            @NotBlank String botKey,

            /** 协议类型码值（smart/app） */
            @NotBlank String type,

            /** 企业 CorpID（app 用） */
            String corpId,

            /** 自建应用 agentId */
            String agentId,

            /** 自建应用 secret 明文（空=沿用） */
            String secret,

            /** 回调验签 token 明文（空=沿用） */
            String token,

            /** 回调 EncodingAESKey 明文（空=沿用） */
            String aesKey,

            /** 接入模式码值（webhook/longconn，空=webhook） */
            String connectionMode,

            /** 长连接 BotID（longconn 用） */
            String wsBotId,

            /** 长连接 Secret 明文（空=沿用） */
            String wsSecret,

            /** agent 内网地址 */
            String agentBaseUrl,

            /** agent API key 明文（空=沿用旧密文；baseUrl 非空且无旧密文时必填，P4 ② fail-closed） */
            String agentApiKey,

            /** 消息类型白名单（逗号分隔，空=text） */
            String allowedMsgTypes,

            /** 是否流式回复 */
            Boolean streaming,

            /** 是否启用（空=true） */
            Boolean enabled
    ) {
    }

    /**
     * 重放请求体。
     */
    public record ReplayRequest(

            /** bot 过滤（null=全部） */
            String botKey,

            /** 最多重放条数 */
            @Min(1) @Max(1000) int limit
    ) {
    }
}
