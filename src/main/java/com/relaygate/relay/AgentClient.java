package com.relaygate.relay;

import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.core.model.UnifiedMessage;

/**
 * agent 投递客户端接口（内网直连 + per-bot API key）。
 */
public interface AgentClient {

    /**
     * 投递一条消息（POST {baseUrl}/api/wecom/message，Header X-Api-Key，Body=UnifiedMessage JSON）。
     * 2xx 即视为投递成功；重试与退避由消费侧按 1s/2s/4s 钉死策略编排，
     * 本层只做超时（10s）与熔断。
     *
     * @param bot     目标 bot 配置
     * @param message 归一化消息（seq 已按 entry id/WAL 行号回填）
     * @throws com.relaygate.common.exception.RelayException DELIVER_FAILED：非 2xx/超时/熔断开启
     */
    void deliver(BotRuntimeConfig bot, UnifiedMessage message);
}
