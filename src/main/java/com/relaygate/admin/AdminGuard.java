package com.relaygate.admin;

import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * /admin/* 运维 token 校验（v2.7 从 AdminController 抽公共——ArchiveQueryController 复用）：
 * token 由 RELAY_ADMIN_TOKEN 注入，留空整体拒绝（fail closed）。
 */
@Component
public class AdminGuard {

    /** 运维 token 头（跨域复用：admin/archive 等） */
    public static final String ADMIN_HEADER = "X-Admin-Token";

    private final String adminToken;

    private final AuditLogger auditLogger;

    public AdminGuard(@Value("${relay.admin-token:}") String adminToken, AuditLogger auditLogger) {
        this.adminToken = adminToken;
        this.auditLogger = auditLogger;
    }

    /** 运维 token 校验（未配置则拒绝一切 admin 请求——fail closed） */
    public void requireAdmin(String presented) {
        if (adminToken == null || adminToken.isBlank()) {
            throw new RelayException(ErrorCode.UNAUTHORIZED, "admin token 未配置（RELAY_ADMIN_TOKEN）");
        }
        boolean match = MessageDigest.isEqual(
                adminToken.getBytes(StandardCharsets.UTF_8),
                presented == null ? new byte[0] : presented.getBytes(StandardCharsets.UTF_8));
        if (!match) {
            auditLogger.log(AuditEvent.builder()
                    .action(com.relaygate.audit.AuditAction.AUTH_FAIL.getCode())
                    .result("admin")
                    .build());
            throw new RelayException(ErrorCode.UNAUTHORIZED, "admin token 不符");
        }
    }
}
