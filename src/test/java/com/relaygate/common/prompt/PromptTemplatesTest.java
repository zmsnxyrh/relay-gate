package com.relaygate.common.prompt;

import com.relaygate.config.RelayProperties;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 提示文案回落层级单测：bot 覆盖 → 全局默认 → 内置兜底。
 */
class PromptTemplatesTest {

    @Test
    void fallsBackToBuiltinWhenNothingConfigured() {
        PromptTemplates templates = new PromptTemplates(new RelayProperties());
        assertEquals("使用人数较多，请稍后再试", templates.resolve(null, PromptKey.BUSY));
        assertEquals("消息过长，请精简后重试", templates.resolve(Map.of(), PromptKey.TOO_LARGE));
        assertEquals("处理失败，请稍后重试", templates.resolve(null, PromptKey.FAIL));
    }

    @Test
    void globalOverridesBuiltin() {
        RelayProperties properties = new RelayProperties();
        Map<String, String> defaults = new HashMap<>();
        defaults.put("busy", "全局繁忙文案");
        properties.setPromptDefaults(defaults);
        PromptTemplates templates = new PromptTemplates(properties);
        assertEquals("全局繁忙文案", templates.resolve(null, PromptKey.BUSY));
        // 未覆盖键仍走内置
        assertEquals("消息过长，请精简后重试", templates.resolve(null, PromptKey.TOO_LARGE));
    }

    @Test
    void botOverridesGlobal() {
        RelayProperties properties = new RelayProperties();
        Map<String, String> defaults = new HashMap<>();
        defaults.put("busy", "全局繁忙文案");
        properties.setPromptDefaults(defaults);
        PromptTemplates templates = new PromptTemplates(properties);
        Map<String, String> botPrompts = new HashMap<>();
        botPrompts.put("busy", "bot 繁忙文案");
        assertEquals("bot 繁忙文案", templates.resolve(botPrompts, PromptKey.BUSY));
    }

    @Test
    void blankBotOverrideFallsThrough() {
        RelayProperties properties = new RelayProperties();
        Map<String, String> defaults = new HashMap<>();
        defaults.put("busy", "全局繁忙文案");
        properties.setPromptDefaults(defaults);
        PromptTemplates templates = new PromptTemplates(properties);
        Map<String, String> botPrompts = new HashMap<>();
        botPrompts.put("busy", "  ");
        assertEquals("全局繁忙文案", templates.resolve(botPrompts, PromptKey.BUSY));
    }
}
