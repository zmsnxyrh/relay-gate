/**
 * PostgreSQL 访问层：Flyway 迁移（resources/db/migration）、
 * bot 配置真身（BotConfigStore：读 DB + 30s 刷新进程内缓存 + yaml 种子兜底）、
 * 死信归档（DeadLetterStore：JSONB 全文 + admin 查询/重放）。
 *
 * <p>项目约定：DB 不在消息主链——配置刷新失败沿用旧值、死信搬运是旁路
 * （先经 Redis stream 缓冲、搬运成功才删），本层任何故障不得影响消息收发。</p>
 *
 * <p>编码约定：MyBatis SQL 只写 resources/mapper/ 下的 XML；
 * 禁 SELECT *、禁外键、禁 @Transactional（用 TransactionTemplate）；
 * DB 异常 catch 后抛类型化 ErrorCode 异常。</p>
 */
package com.relaygate.db;
