/**
 * 审计日志层：relay 记全量（含被拦截/限流、agent 收不到的消息），
 * 是唯一持久内容留痕。实现：全量 JSON 独立 appender 写 JSONL 滚动文件（脱敏开关），
 * Promtail 采集进 Loki（保留 ~30d）；Loki 不可用时文件仍在，审计不丢。
 */
package com.relaygate.audit;
