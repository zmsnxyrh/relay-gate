package com.relaygate.callback;

import com.relaygate.archive.ArchiveRecorder;
import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.crypto.WxCryptFactory;
import com.relaygate.callback.normalize.SmartBotNormalizer;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.core.pipeline.IngestPipeline;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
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
 * 智能机器人回调未知 bot 错误语义单测（P3）：
 * callback 包有意不走全局 advice（企微只看状态码），入口守卫必须就地消化——
 * 未知 bot GET（echostr 验证）→404 空体、POST 全参→404 空体、缺参→400（Spring 参数绑定）。
 * standalone MockMvc 不注册 advice，恰好复现生产口径（修复前裸 500）。
 */
class BotCallbackControllerUnknownBotTest {

    private BotConfigRegistry botConfigRegistry;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        botConfigRegistry = Mockito.mock(BotConfigRegistry.class);
        Mockito.when(botConfigRegistry.getBot("ghost-bot")).thenReturn(Optional.empty());
        BotCallbackController controller = new BotCallbackController(
                botConfigRegistry,
                Mockito.mock(WxCryptFactory.class),
                Mockito.mock(SmartBotNormalizer.class),
                Mockito.mock(IngestPipeline.class),
                Mockito.mock(StreamSessionManager.class),
                Mockito.mock(DegradedState.class),
                Mockito.mock(ArchiveRecorder.class),
                Mockito.mock(PromptTemplates.class),
                Mockito.mock(AuditLogger.class));
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    /** 未知 bot GET echostr 验证 → 404 空体（修复前裸 500） */
    @Test
    void unknownBotGetVerifyUrlReturns404() throws Exception {
        mvc.perform(get("/callback/ghost-bot")
                        .param("msg_signature", "sig")
                        .param("timestamp", "123")
                        .param("nonce", "n")
                        .param("echostr", "e"))
                .andExpect(status().isNotFound())
                .andExpect(content().string(""));
    }

    /** 未知 bot POST 全参 → 404 空体（守卫先于验签解密，不触 crypto） */
    @Test
    void unknownBotPostFullParamsReturns404() throws Exception {
        mvc.perform(post("/callback/ghost-bot")
                        .param("timestamp", "123")
                        .param("nonce", "n")
                        .param("msg_signature", "sig")
                        .contentType("application/json")
                        .content("{\"encrypt\":\"x\"}"))
                .andExpect(status().isNotFound())
                .andExpect(content().string(""));
    }

    /** 缺参（必填 query 参数缺失）→ 400：Spring 参数绑定拒绝，不进控制器 */
    @Test
    void missingParamsReturns400() throws Exception {
        mvc.perform(get("/callback/ghost-bot"))
                .andExpect(status().isBadRequest());
    }
}
