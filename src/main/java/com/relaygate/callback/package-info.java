/**
 * 企微回调接入层：智能机器人 JSON / 自建应用 XML 双协议入口。
 * GET echostr 验证（1s 内应答）、POST 回调验签解密、事件分流（消息事件进管道，
 * 流式拉取走控制面，白名单外事件静默忽略+审计留痕）。
 * crypto 子包：签名/加解密原语与两套协议外层包装（分别实现）。
 */
package com.relaygate.callback;
