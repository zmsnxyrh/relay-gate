/**
 * 长连接接入域（v2.5）：智能机器人第三接入 adapter——出站 wss 收明文 JSON 帧事件，
 * 管道/投递/门后零改动。含 WsBotConnection（订阅/心跳/退避重连）、WsLeaderElector（per-bot
 * SETNX 选主 + 踢连 fence）、LongConnIngestAdapter（事件→归一化→管道，先落盘后推首帧占位）、
 * StreamPusher（流式拉→推反转：节流合并/finish 直发/10min 强制收尾）、LongConnResponder（send 出站门面）。
 * 协议帧格式集中收在 {@link com.relaygate.longconn.WsFrames}（官方文档变更只改一处）。
 */
package com.relaygate.longconn;
