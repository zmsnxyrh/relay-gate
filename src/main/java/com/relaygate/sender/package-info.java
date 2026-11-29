/**
 * 企微发送层：SendApi（response_url 代发，一次性 1h 有效、用后即删、不外传）、
 * PushApi（webhook 型内置 20 条/分钟限速、45009 透传；app 型 access_token + appchat/send）、
 * AccessTokenManager（2h 缓存 + SETNX 抢刷新）、ChatTargetRegistry（chat→webhook/chatid 映射）。
 * push 失败不自动重试（下游无幂等 ID，防重复），返回错误码由 agent 决定。
 */
package com.relaygate.sender;
