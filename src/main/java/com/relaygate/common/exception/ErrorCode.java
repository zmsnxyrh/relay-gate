package com.relaygate.common.exception;

/**
 * 全局错误码。
 *
 * <p>code 段位约定：1xxx 接入层 / 2xxx 管道拦截 / 3xxx 队列与投递 / 4xxx 回复与推送 / 5xxx 存储与基础设施。</p>
 */
public enum ErrorCode {

    /** 请求参数不合法（缺字段/格式错误） */
    BAD_REQUEST(1001, "请求参数不合法"),

    /** 回调验签失败（msg_signature 与计算值不符） */
    SIGN_VERIFY_FAILED(1002, "验签失败"),

    /** 防重放窗口外（timestamp 超出 ±5min） */
    REPLAY_WINDOW(1003, "消息时间戳超出防重放窗口"),

    /** 解密失败（AES 结构损坏 / receiveid 不匹配） */
    DECRYPT_FAILED(1004, "解密失败"),

    /** botKey 未配置（PG 与种子 yaml 均无此 bot） */
    BOT_NOT_FOUND(1005, "机器人未配置"),

    /** API key / 运维 token 校验失败 */
    UNAUTHORIZED(1006, "鉴权失败"),

    /** 消息类型不在白名单 */
    TYPE_FILTERED(2001, "消息类型不在白名单"),

    /** msgid 去重命中 */
    DUPLICATED(2002, "重复消息"),

    /** 消息体超长 */
    SIZE_EXCEEDED(2003, "消息过长"),

    /** 四级限流超限 */
    RATE_LIMITED(2004, "使用人数较多，请稍后再试"),

    /** XADD 失败（连接错误/超时/OOM） */
    XADD_FAILED(3001, "入队失败"),

    /** WAL 写入失败（磁盘满等），回 500 不 ACK 交给企微重试 */
    WAL_WRITE_FAILED(3002, "本地兜底写入失败"),

    /** agent 投递失败（重试耗尽后进死信） */
    DELIVER_FAILED(3003, "投递失败"),

    /** Redis 处于降级状态，该 API 依赖 Redis 会话/寻址状态暂不可用 */
    DEGRADED(4001, "服务降级中"),

    /** 流式会话不存在或已结束 */
    SESSION_NOT_FOUND(4002, "流式会话不存在"),

    /** response_url 已使用（一次性） */
    RESPONSE_URL_USED(4003, "回复凭据已使用"),

    /** response_url 已过期（1 小时有效） */
    RESPONSE_URL_EXPIRED(4004, "回复凭据已过期"),

    /** 企微 API 出站调用失败（webhook/appchat/gettoken） */
    WECOM_API_FAILED(4005, "企微 API 调用失败"),

    /** access_token 获取/刷新失败 */
    TOKEN_UNAVAILABLE(4006, "access_token 不可用"),

    /** 长连接出站不可用（断线/切主窗口/peer 转发失败；longconn send 失败不消耗凭据） */
    WS_UNAVAILABLE(4007, "长连接出站不可用"),

    /** ES 归档查询不可用（/admin/archive 返回 503） */
    ARCHIVE_UNAVAILABLE(4008, "归档查询不可用"),

    /** PG 操作失败（DB 不在消息主链） */
    PG_UNAVAILABLE(5001, "数据库不可用"),

    /** 凭证加解密失败（主密钥未注入/AES-GCM 密文损坏） */
    CREDENTIAL_DECRYPT_FAILED(5002, "凭证解密失败"),

    /** 归档写入失败（fail-closed 开启时入站消息按拦截处理） */
    ARCHIVE_WRITE_FAILED(5004, "归档写入失败"),

    /** 内部状态错误（不应到达的分支） */
    INTERNAL_ERROR(5003, "内部错误");

    /** 错误码数值 */
    private final int code;

    /** 默认文案（中文，可被上层覆盖） */
    private final String message;

    ErrorCode(int code, String message) {
        this.code = code;
        this.message = message;
    }

    public int getCode() {
        return code;
    }

    public String getMessage() {
        return message;
    }
}
