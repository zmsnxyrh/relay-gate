/**
 * 流式回复会话层：stream 占位应答（ACK 携带投递 ID，群内出现
 * 「正在输入」气泡）、append 增量写入、拉取刷新事件应答（控制面直接应答，不进管道）、
 * 超时自动 finish 防气泡悬挂。会话状态存 Redis（relay:ss:{messageId}，TTL 1h）。
 */
package com.relaygate.stream;
