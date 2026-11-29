package com.relaygate.common.prompt;

/**
 * 提示文案模板键。
 * Bot 配置的 prompts map 与全局默认均以此枚举的 key 存取，禁裸字符串。
 */
public enum PromptKey {

    /** 消息超长提示 */
    TOO_LARGE("too_large"),

    /** 限流繁忙提示 */
    BUSY("busy"),

    /** agent 处理失败提示（死信补发/流式失败兜底） */
    FAIL("fail"),

    /** 长连接欢迎语（enter_chat 5s 窗口内 relay 模板直回） */
    WELCOME("welcome");

    /** 存储键名（bot_config.prompts 的 JSON 字段 / yaml 种子同构） */
    private final String key;

    PromptKey(String key) {
        this.key = key;
    }

    public String getKey() {
        return key;
    }
}
