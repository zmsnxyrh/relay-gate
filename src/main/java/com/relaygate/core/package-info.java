/**
 * 消息管道核心层：model（UnifiedMessage 归一化模型 + raw 兜底）、
 * pipeline（防重放→去重→白名单→大小→限流→审计→入队）、dedup（msgid 去重，
 * 键含 botKey 命名空间）、ratelimit（四级令牌桶 Lua + Redis 故障期本地降级桶）。
 */
package com.relaygate.core;
