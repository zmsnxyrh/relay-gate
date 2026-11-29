package com.relaygate.callback.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 两套协议加解密包装工厂：按 botKey+凭证指纹缓存实例（凭证轮换自动失效）。
 */
@Component
public class WxCryptFactory {

    /** 共享随机源 */
    private final SecureRandom random = new SecureRandom();

    /** 智能机器人包装缓存（key = botKey|token|aesKey） */
    private final ConcurrentHashMap<String, SmartBotCrypt> smartCache = new ConcurrentHashMap<>();

    /** 自建应用包装缓存（key = botKey|token|aesKey|corpId） */
    private final ConcurrentHashMap<String, AppXmlCrypt> appCache = new ConcurrentHashMap<>();

    /**
     * 取智能机器人包装（bot 协议不符则报错）。
     *
     * @param bot 运行时配置
     * @return JSON 包装实例
     */
    public SmartBotCrypt smartCrypt(BotRuntimeConfig bot) {
        requireType(bot, BotType.SMART);
        String key = bot.botKey() + "|" + bot.token() + "|" + bot.aesKey();
        return smartCache.computeIfAbsent(key,
                k -> new SmartBotCrypt(bot.token(), bot.aesKey(), random));
    }

    /**
     * 取自建应用包装（bot 协议不符则报错）。
     *
     * @param bot 运行时配置
     * @return XML 包装实例
     */
    public AppXmlCrypt appCrypt(BotRuntimeConfig bot) {
        requireType(bot, BotType.APP);
        String key = bot.botKey() + "|" + bot.token() + "|" + bot.aesKey() + "|" + bot.corpId();
        return appCache.computeIfAbsent(key,
                k -> new AppXmlCrypt(bot.token(), bot.corpId(), bot.aesKey(), random));
    }

    private void requireType(BotRuntimeConfig bot, BotType expected) {
        if (bot.type() != expected) {
            throw new RelayException(ErrorCode.BAD_REQUEST,
                    "botKey=" + bot.botKey() + " 协议为 " + bot.type() + "，与要求的 " + expected + " 不符");
        }
    }
}
