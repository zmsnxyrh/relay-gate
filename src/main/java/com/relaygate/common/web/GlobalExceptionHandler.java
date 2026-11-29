package com.relaygate.common.web;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

/**
 * 全局异常 → 统一错误体 {code, message, traceId}。
 * 回调端点（/callback/*）不走本 Advice 的 JSON 体——企微侧只看 HTTP 状态码，
 * 回调控制器自行消化异常返回空 200 或 5xx（见各 Controller）。
 * 归档查询口（/admin/archive）是运维 API，2026-11-25 纳入。
 */
@Slf4j
@RestControllerAdvice(basePackages = {"com.relaygate.sender", "com.relaygate.admin", "com.relaygate.archive"})
public class GlobalExceptionHandler {

    /**
     * 业务异常：按 ErrorCode 映射 HTTP 状态。
     *
     * @param e 业务异常
     * @return JSON 错误体
     */
    @ExceptionHandler(RelayException.class)
    public ResponseEntity<Map<String, Object>> handleRelay(RelayException e) {
        HttpStatus status = mapStatus(e.getErrorCode());
        log.warn("业务异常 code={} detail={}", e.getErrorCode().getCode(), e.getMessage());
        return ResponseEntity.status(status).body(Map.of(
                "code", e.getErrorCode().getCode(),
                "message", e.getErrorCode().getMessage(),
                "traceId", String.valueOf(MDC.get("traceId"))));
    }

    /** 参数校验失败（@Valid） */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> handleValidation(MethodArgumentNotValidException e) {
        String detail = e.getBindingResult().getFieldErrors().stream()
                .map(f -> f.getField() + ": " + f.getDefaultMessage())
                .findFirst().orElse("参数不合法");
        return ResponseEntity.badRequest().body(Map.of(
                "code", ErrorCode.BAD_REQUEST.getCode(),
                "message", detail,
                "traceId", String.valueOf(MDC.get("traceId"))));
    }

    /** 请求体不可读（JSON/XML 解析失败） */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, Object>> handleUnreadable(HttpMessageNotReadableException e) {
        return ResponseEntity.badRequest().body(Map.of(
                "code", ErrorCode.BAD_REQUEST.getCode(),
                "message", "请求体解析失败",
                "traceId", String.valueOf(MDC.get("traceId"))));
    }

    /** 兜底 */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleOther(Exception e) {
        log.error("未预期异常", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                "code", ErrorCode.INTERNAL_ERROR.getCode(),
                "message", ErrorCode.INTERNAL_ERROR.getMessage(),
                "traceId", String.valueOf(MDC.get("traceId"))));
    }

    /** ErrorCode → HTTP 状态映射（固定口径，README 错误码表同源） */
    private HttpStatus mapStatus(ErrorCode code) {
        return switch (code) {
            case UNAUTHORIZED -> HttpStatus.UNAUTHORIZED;
            case BOT_NOT_FOUND, SESSION_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case SIGN_VERIFY_FAILED, REPLAY_WINDOW, DECRYPT_FAILED, TYPE_FILTERED, DUPLICATED,
                 SIZE_EXCEEDED, RATE_LIMITED -> HttpStatus.FORBIDDEN;
            case RESPONSE_URL_USED, RESPONSE_URL_EXPIRED -> HttpStatus.CONFLICT;
            case DEGRADED, PG_UNAVAILABLE, WS_UNAVAILABLE, ARCHIVE_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            case WECOM_API_FAILED, TOKEN_UNAVAILABLE -> HttpStatus.BAD_GATEWAY;
            case WAL_WRITE_FAILED, XADD_FAILED, DELIVER_FAILED, INTERNAL_ERROR,
                 CREDENTIAL_DECRYPT_FAILED, ARCHIVE_WRITE_FAILED -> HttpStatus.INTERNAL_SERVER_ERROR;
            case BAD_REQUEST -> HttpStatus.BAD_REQUEST;
        };
    }
}
