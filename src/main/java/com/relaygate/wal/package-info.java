/**
 * 本地 WAL 兜底层：JSONL 写入（每条 fsync + 64MB 滚动，坏行跳过）、
 * 故障探测重放（每 30s，逐条「msgid 去重→XADD」，整文件完成才删）、
 * 降级状态机与本地降级限流/流式占位联动。
 * WAL 目录必须落持久卷（prd 为 StatefulSet PVC），禁止容器临时盘。
 */
package com.relaygate.wal;
