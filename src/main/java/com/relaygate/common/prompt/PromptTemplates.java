package com.relaygate.common.prompt;

import com.relaygate.config.RelayProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 提示文案解析：全局默认模板 + per-bot 覆盖。
 * bot 覆盖缺键时回落全局默认，避免配置不全导致空提示。
 */
@Component
@RequiredArgsConstructor
public class PromptTemplates {

    /** 内置兜底文案（yaml 与 bot 均未配置时使用） */
    private static final Map<PromptKey, String> DEFAULTS = Map.of(
            PromptKey.TOO_LARGE, "消息过长，请精简后重试",
            PromptKey.BUSY, "使用人数较多，请稍后再试",
            PromptKey.FAIL, "处理失败，请稍后重试",
            PromptKey.WELCOME, "你好，我是机器人助手，有什么可以帮你？"   // longconn enter_chat 5s 窗口直回
    );

    /** 全局配置绑定（prompt-defaults 键，yaml 可覆盖内置文案） */
    private final RelayProperties relayProperties;

    /**
     * 取生效文案。
     *
     * @param botPrompts bot 级覆盖（可为 null，来自 bot_config.prompts）
     * @param key        文案键
     * @return bot 覆盖 → 全局默认 → 内置兜底，逐级回落
     */
    public String resolve(Map<String, String> botPrompts, PromptKey key) {
        if (botPrompts != null) {
            String overridden = botPrompts.get(key.getKey());
            if (notBlank(overridden)) {
                return overridden;
            }
        }
        String globalVal = relayProperties.getPromptDefaults().get(key.getKey());
        return notBlank(globalVal) ? globalVal : DEFAULTS.get(key);
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
