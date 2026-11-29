/**
 * 运维管理面：死信查询/重放（基于 PG 死信表，重放=重新 XADD 主队列，
 * response_url 未过期补发「处理失败请重试」）、配置刷新触发。
 * 仅内网入口 + 独立运维 token；业务方持 per-bot key，不授重放权限。
 */
package com.relaygate.admin;
