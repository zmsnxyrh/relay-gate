package com.relaygate.sender;

import com.relaygate.common.exception.RelayException;

/**
 * 主动推送服务（push 通道：webhook 型 / app 型）。
 */
public interface PushService {

    /**
     * 推送消息（失败不自动重试——下游无幂等 ID）。
     *
     * @param request 推送请求
     * @param apiKey  请求方携带的 per-bot API key
     * @throws RelayException UNAUTHORIZED / BAD_REQUEST（通道参数/映射缺失）/
     *                        WECOM_API_FAILED（含 webhook 45009 限速透传）/ DEGRADED（app 型降级期）
     */
    void push(PushRequest request, String apiKey);
}
