/**
 * 公共支撑层：类型化 ErrorCode 异常体系（异常构造第一参必须传
 * ErrorCode 枚举常量，禁裸字符串）、traceId（messageId 全链路串联）、
 * 分场景提示文案模板（超长/繁忙/失败，per-bot 可覆盖）。
 */
package com.relaygate.common;
