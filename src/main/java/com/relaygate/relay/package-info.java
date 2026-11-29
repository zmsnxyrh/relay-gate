/**
 * agent 投递客户端：per-bot 内网路由（per-bot baseUrl + X-Api-Key）、
 * Resilience4j 超时/重试/熔断。2xx 即视为投递成功（XACK 判据），调用超时 10s；
 * agent 须按 msgId 幂等（at-least-once 会重复投递）。
 */
package com.relaygate.relay;
