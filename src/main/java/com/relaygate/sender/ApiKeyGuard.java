package com.relaygate.sender;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * /api/v1/* 的 per-bot API key 鉴权。
 */
@Component
public class ApiKeyGuard {

    /** 鉴权头 */
    public static final String HEADER = "X-Api-Key";

    /**
     * 校验请求 key 与 bot 配置一致（常量时间比较）。
     *
     * @param bot            目标 bot
     * @param presentedKey 请求头携带 key
     * @throws RelayException UNAUTHORIZED：不一致或缺失
     */
    public void requireKey(BotRuntimeConfig bot, String presentedKey) {
        if (presentedKey == null || presentedKey.isBlank() || bot.agentApiKey() == null) {
            throw new RelayException(ErrorCode.UNAUTHORIZED, "botKey=" + bot.botKey() + " API key 缺失");
        }
        boolean match = MessageDigest.isEqual(
                bot.agentApiKey().getBytes(StandardCharsets.UTF_8),
                presentedKey.getBytes(StandardCharsets.UTF_8));
        if (!match) {
            throw new RelayException(ErrorCode.UNAUTHORIZED, "botKey=" + bot.botKey() + " API key 不符");
        }
    }
}
