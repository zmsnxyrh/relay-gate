package com.relaygate.callback;

import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.crypto.WxCryptFactory;
import com.relaygate.callback.normalize.AppXmlNormalizer;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.core.pipeline.IngestPipeline;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.Optional;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 自建应用回调未知 bot 错误语义单测（P3 同型）：
 * AppCallbackController 入口守卫与智能机器人同口径——未知 bot GET→404 空体、
 * POST 全参→404 空体、缺参→400。standalone MockMvc 不注册 advice，复现生产口径。
 */
class AppCallbackControllerUnknownBotTest {

    private BotConfigRegistry botConfigRegistry;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        botConfigRegistry = Mockito.mock(BotConfigRegistry.class);
        Mockito.when(botConfigRegistry.getBot("ghost-bot")).thenReturn(Optional.empty());
        AppCallbackController controller = new AppCallbackController(
                botConfigRegistry,
                Mockito.mock(WxCryptFactory.class),
                Mockito.mock(AppXmlNormalizer.class),
                Mockito.mock(IngestPipeline.class),
                Mockito.mock(AuditLogger.class));
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    /** 未知 bot GET echostr 验证 → 404 空体（修复前裸 500） */
    @Test
    void unknownBotGetVerifyUrlReturns404() throws Exception {
        mvc.perform(get("/callback/app/ghost-bot")
                        .param("msg_signature", "sig")
                        .param("timestamp", "123")
                        .param("nonce", "n")
                        .param("echostr", "e"))
                .andExpect(status().isNotFound())
                .andExpect(content().string(""));
    }

    /** 未知 bot POST 全参 → 404 空体（守卫先于 XML 验签解密） */
    @Test
    void unknownBotPostFullParamsReturns404() throws Exception {
        mvc.perform(post("/callback/app/ghost-bot")
                        .param("msg_signature", "sig")
                        .param("timestamp", "123")
                        .param("nonce", "n")
                        .contentType("application/xml")
                        .content("<xml><encrypt><![CDATA[x]]></encrypt></xml>"))
                .andExpect(status().isNotFound())
                .andExpect(content().string(""));
    }

    /** 缺参（必填 query 参数缺失）→ 400：Spring 参数绑定拒绝，不进控制器 */
    @Test
    void missingParamsReturns400() throws Exception {
        mvc.perform(post("/callback/app/ghost-bot"))
                .andExpect(status().isBadRequest());
    }
}
