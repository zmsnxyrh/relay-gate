/**
 * 队列层：MessageProducer（XADD / 高水位 80% 分流停止直写）、
 * StreamConsumer（虚拟线程消费、at-least-once、XCLAIM 回收 pending、
 * 1s/2s/4s 钉死退避重试、死信流转：重试 3 次进死信 stream 缓冲 → 后台搬运落 PG）。
 * 未来换 MQ 的触发条件见 ，届时仅替换本包实现。
 */
package com.relaygate.queue;
