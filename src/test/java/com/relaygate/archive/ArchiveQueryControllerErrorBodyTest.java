package com.relaygate.archive;

import com.relaygate.admin.AdminGuard;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.web.GlobalExceptionHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 归档查询口错误体单测：/admin/archive 是运维 API，异常须走
 * 全局 advice 统一 {code,message,traceId}——advice basePackages 原缺 archive 包，dev 实测
 * ES 异常期返回 Spring 默认错误体裸 500、token 错也 500（应 401）。
 * standalone MockMvc 显式注册 advice 且遵守 basePackages（修复前两条全红）。
 */
class ArchiveQueryControllerErrorBodyTest {

    private AdminGuard adminGuard;

    private ArchiveQueryService archiveQueryService;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        adminGuard = Mockito.mock(AdminGuard.class);
        archiveQueryService = Mockito.mock(ArchiveQueryService.class);
        ArchiveQueryController controller = new ArchiveQueryController(adminGuard, archiveQueryService);
        mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    /** ES 异常（dev 实测现象）：503 + 4008，不再是裸 500 默认错误体 */
    @Test
    void esFailureReturnsUnifiedServiceUnavailableBody() throws Exception {
        Mockito.when(archiveQueryService.query(Mockito.any()))
                .thenThrow(new RelayException(ErrorCode.ARCHIVE_UNAVAILABLE, "ES 查询失败: fielddata"));
        mvc.perform(get("/admin/archive")
                        .header(AdminGuard.ADMIN_HEADER, "right-token")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value(4008))
                .andExpect(jsonPath("$.message").value("归档查询不可用"))
                .andExpect(jsonPath("$.traceId").exists());
    }

    /** token 错（同一根因的另一出口）：401 + 1006，不再裸 500 */
    @Test
    void wrongTokenReturnsUnifiedUnauthorizedBody() throws Exception {
        Mockito.doThrow(new RelayException(ErrorCode.UNAUTHORIZED, "admin token 不符"))
                .when(adminGuard).requireAdmin(Mockito.any());
        mvc.perform(get("/admin/archive")
                        .header(AdminGuard.ADMIN_HEADER, "wrong-token")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value(1006));
    }

    /** 未预期异常：兜底 500 + 5003，统一体而非 Spring 默认错误体 */
    @Test
    void unexpectedFailureReturnsUnifiedInternalBody() throws Exception {
        Mockito.when(archiveQueryService.query(Mockito.any()))
                .thenThrow(new IllegalStateException("boom"));
        mvc.perform(get("/admin/archive")
                        .header(AdminGuard.ADMIN_HEADER, "right-token")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value(5003));
    }
}
