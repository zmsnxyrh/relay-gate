package com.relaygate.sender;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Map;

/**
 * 自建应用 access_token 管理：relay:token:{botKey} 缓存（TTL ~2h），
 * 过期多实例 SETNX 抢锁刷新（锁 TTL 30s），刷新失败方短暂等待后重读。
 * 依赖 Redis 会话/缓存——降级期 503。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AccessTokenManager {

    /** gettoken 端点 */
    static final String GETTOKEN_URL = "https://qyapi.weixin.qq.com/cgi-bin/gettoken";

    /** 刷新锁 TTL */
    private static final Duration LOCK_TTL = Duration.ofSeconds(30);

    /** token 提前过期缓冲（秒） */
    private static final long EXPIRY_BUFFER_SECONDS = 300;

    /** 抢锁失败方等待重读上限 */
    private static final long WAIT_FOR_REFRESH_MS = 3000;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 出站客户端 */
    private final RestClient restClient = buildClient();

    /**
     * 取 access_token（缓存命中直接返回；未命中抢锁刷新）。
     *
     * @param bot 目标 bot 配置（须为自建应用）
     * @return access_token
     * @throws RelayException DEGRADED（Redis 降级）/ TOKEN_UNAVAILABLE（企微侧失败）
     */
    public String getToken(BotRuntimeConfig bot) {
        if (!degradedState.isRedisHealthy()) {
            throw new RelayException(ErrorCode.DEGRADED, "Redis 降级期 push·app 通道不可用");
        }
        String tokenKey = RedisKeys.accessToken(bot.botKey());
        try {
            String cached = redisTemplate.opsForValue().get(tokenKey);
            if (cached != null && !cached.isBlank()) {
                return cached;
            }
            String lockKey = RedisKeys.accessTokenLock(bot.botKey());
            Boolean locked = redisTemplate.opsForValue().setIfAbsent(lockKey, "1", LOCK_TTL);
            if (Boolean.TRUE.equals(locked)) {
                try {
                    fetchAndCache(bot);
                } finally {
                    redisTemplate.delete(lockKey);
                }
            } else {
                // 抢锁失败：等待持锁者写回后重读
                waitForRefresh(tokenKey);
            }
            String token = redisTemplate.opsForValue().get(tokenKey);
            if (token == null || token.isBlank()) {
                throw new RelayException(ErrorCode.TOKEN_UNAVAILABLE, "botKey=" + bot.botKey());
            }
            return token;
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            degradedState.markRedisDown("token 缓存访问异常: " + e.getMessage());
            throw new RelayException(ErrorCode.DEGRADED, "token 缓存访问失败", e);
        }
    }

    /**
     * 调企微 gettoken 并写缓存。
     * 异常分类：企微 HTTP/网络故障 → TOKEN_UNAVAILABLE（不得触发降级——那是 Redis 的语义）；
     * Redis 写缓存故障原样上抛，由 getToken 外层判降级。
     */
    private void fetchAndCache(BotRuntimeConfig bot) {
        String body;
        try {
            body = fetchTokenBody(bot);
        } catch (Exception e) {
            // 企微侧网络/HTTP 故障 ≠ Redis 故障：误 markRedisDown 会把整个服务切降级（回调改走 WAL）。
            // 只记异常类名：RestClient 异常 message 含完整 URL（corpsecret 在 query 里），禁止入日志
            throw new RelayException(ErrorCode.TOKEN_UNAVAILABLE,
                    "gettoken 调用失败: " + e.getClass().getSimpleName(), e);
        }
        String token;
        long expiresIn;
        try {
            JsonNode node = MAPPER.readTree(body);
            int errcode = node.path("errcode").asInt(0);
            if (errcode != 0) {
                throw new RelayException(ErrorCode.TOKEN_UNAVAILABLE,
                        "gettoken errcode=" + errcode + " errmsg=" + node.path("errmsg").asText());
            }
            token = node.path("access_token").asText();
            expiresIn = node.path("expires_in").asLong(7200);
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            throw new RelayException(ErrorCode.TOKEN_UNAVAILABLE, "gettoken 响应解析失败", e);
        }
        // 写缓存（Redis 故障原样上抛 → getToken 外层 markRedisDown，分类正确）
        redisTemplate.opsForValue().set(RedisKeys.accessToken(bot.botKey()), token,
                Duration.ofSeconds(Math.max(60, expiresIn - EXPIRY_BUFFER_SECONDS)));
    }

    /** gettoken HTTP 调用（独立方法便于单测注入网络故障） */
    String fetchTokenBody(BotRuntimeConfig bot) {
        return restClient.get()
                .uri(GETTOKEN_URL + "?corpid={corp}&corpsecret={secret}",
                        bot.corpId() == null ? "" : bot.corpId(),
                        bot.secret() == null ? "" : bot.secret())
                .retrieve()
                .body(String.class);
    }

    /** 持锁者写回等待（200ms 步进，上限 3s） */
    private void waitForRefresh(String tokenKey) {
        long deadline = System.currentTimeMillis() + WAIT_FOR_REFRESH_MS;
        while (System.currentTimeMillis() < deadline) {
            sleepQuiet(200);
            String token = redisTemplate.opsForValue().get(tokenKey);
            if (token != null && !token.isBlank()) {
                return;
            }
        }
    }

    private RestClient buildClient() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) Duration.ofSeconds(3).toMillis());
        factory.setReadTimeout((int) Duration.ofSeconds(5).toMillis());
        return RestClient.builder().requestFactory(factory).build();
    }

    private static void sleepQuiet(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
