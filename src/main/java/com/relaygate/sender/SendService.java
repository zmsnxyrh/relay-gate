package com.relaygate.sender;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;

/**
 * 一次性回复服务（send 通道）：webhook bot 按 messageId 反查 response_url 代发（一次性、用后即删）；
 * longconn bot 无 response_url，改经 WS aibot_respond_msg 直发（24h 窗口），
 * 写出成功（平台 ack）才消耗凭据、失败复活可重试。
 */
public interface SendService {

    /**
     * 代发回复。
     *
     * @param request   回复请求
     * @param apiKey    请求方携带的 per-bot API key
     * @param forwarded 是否 peer 转发请求（防环：转发请求不再二次转发，切主窗口直接 503）
     * @throws RelayException UNAUTHORIZED / DEGRADED / RESPONSE_URL_USED / RESPONSE_URL_EXPIRED /
     *                        WECOM_API_FAILED / WS_UNAVAILABLE / BAD_REQUEST（自建应用无 response_url）
     */
    void send(SendRequest request, String apiKey, boolean forwarded);
}
