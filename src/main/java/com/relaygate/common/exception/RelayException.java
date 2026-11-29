package com.relaygate.common.exception;

import lombok.Getter;

/**
 * relay 统一业务异常：构造第一参必须传 {@link ErrorCode} 枚举常量，
 * detail 携带上下文（botKey/messageId/原因等），供日志与错误响应定位。
 */
@Getter
public class RelayException extends RuntimeException {

    /** 类型化错误码 */
    private final ErrorCode errorCode;

    public RelayException(ErrorCode errorCode) {
        super(errorCode.getMessage());
        this.errorCode = errorCode;
    }

    public RelayException(ErrorCode errorCode, String detail) {
        super(errorCode.getMessage() + ": " + detail);
        this.errorCode = errorCode;
    }

    public RelayException(ErrorCode errorCode, String detail, Throwable cause) {
        super(errorCode.getMessage() + ": " + detail, cause);
        this.errorCode = errorCode;
    }
}
