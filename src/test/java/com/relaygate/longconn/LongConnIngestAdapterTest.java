package com.relaygate.longconn;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditLogger;
import com.relaygate.callback.normalize.SmartBotNormalizer;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.pipeline.IngestOutcome;
import com.relaygate.core.pipeline.IngestPipeline;
import com.relaygate.core.pipeline.InterceptReason;
import com.relaygate.core.ratelimit.RateLevel;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 长连接接入适配器单测：<b>先落盘后推首帧</b>红线（v2.3 A1 口径平移）、降级繁忙终帧、
 * 拦截提示载体反转、静默拦截不推帧、WAL 失败不推帧。
 */
@ExtendWith(MockitoExtension.class)
class LongConnIngestAdapterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Mock
    private IngestPipeline pipeline;

    @Mock
    private StreamSessionManager streamSessionManager;

    @Mock
    private StreamPusher streamPusher;

    /** 归档记录器 mock */
    @org.mockito.Mock
    private com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 逐帧出站审计 mock */
    @Mock
    private StreamFrameAudit streamFrameAudit;

    private WsTestSupport.FakeTransport transport;

    private WsConnectionRegistry registry;

    private DegradedState degradedState;

    private LongConnIngestAdapter adapter;

    private BotRuntimeConfig bot;

    @BeforeEach
    void setUp() {
        transport = new WsTestSupport.FakeTransport();
        registry = new WsConnectionRegistry();
        registry.register("demo", WsTestSupport.subscribedConnection(
                transport, new WsTestSupport.FakeTiming(), new WsTestSupport.RecordingCallback()));
        degradedState = new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
        adapter = new LongConnIngestAdapter(new SmartBotNormalizer(), pipeline, streamSessionManager,
                streamPusher, registry, new PromptTemplates(new RelayProperties()), degradedState,
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()),
                archiveRecorder, streamFrameAudit);
        bot = longconnBot(Map.of());
    }

    @Test
    void acceptedStreamingPushesFirstFrameOnlyAfterPersist() throws Exception {
        // 管道处理瞬间不得已有任何应答帧；
        // 会话 create 先于 process（v2.9.1 竞态修复：XADD 对消费者可见即可能 append）
        org.mockito.InOrder inOrder = org.mockito.Mockito.inOrder(streamSessionManager, pipeline);
        when(pipeline.process(any(), any())).thenAnswer(inv -> {
            assertTrue(transport.sent.stream().noneMatch(s -> s.contains("aibot_respond_msg")),
                    "管道未返回（未落盘）前不得推送应答帧");
            // 模拟真实管道：回传预分配 messageId（与前置 create 同 id）
            return IngestOutcome.accepted(inv.getArgument(1), "1-1", false);
        });
        adapter.handleMessage(bot, msgFrame("r-1", "m-1"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        org.mockito.ArgumentCaptor<String> createdId = org.mockito.ArgumentCaptor.forClass(String.class);
        inOrder.verify(streamSessionManager).create(createdId.capture());
        inOrder.verify(pipeline).process(any(), any());
        String frame = transport.sentJsonContaining("aibot_respond_msg");
        assertTrue(frame.contains(createdId.getValue()), "stream.id 应为前置 create 的投递 messageId");
        assertTrue(frame.contains("\"finish\":false"));
        transport.ackSentContaining("aibot_respond_msg", 0);
        verify(streamPusher, timeout(2000)).register(createdId.getValue(), "demo", "r-1");
    }

    @Test
    void interceptedPromptArchivedAsSystemPrompt() throws Exception {
        // v2.7  出·系统提示：拦截提示（载体反转主动推）渲染后归档 channel=system
        when(pipeline.process(any(), any())).thenReturn(
                IngestOutcome.intercepted(InterceptReason.RATE_LIMITED, null, "使用人数较多"));
        adapter.handleMessage(bot, msgFrame("r-5", "m-5"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        org.mockito.Mockito.verify(archiveRecorder).recordSystemPrompt(
                org.mockito.ArgumentMatchers.eq(bot),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("使用人数较多"));
    }

    @Test
    void degradedStreamingPushesBusyFinalFrameWithoutPlaceholder() throws Exception {
        degradedState.markRedisDown("test");
        when(pipeline.process(any(), any())).thenReturn(IngestOutcome.accepted("mid-8", "wal:1:1", true));
        adapter.handleMessage(bot, msgFrame("r-2", "m-2"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        String frame = transport.sentJsonContaining("aibot_respond_msg");
        assertTrue(frame.contains("\"finish\":true"), "降级期应直接推繁忙终帧");
        assertTrue(frame.contains("使用人数较多"));
        verify(streamSessionManager, never()).create(anyString());
        verify(streamPusher, never()).register(anyString(), anyString(), anyString());
    }

    @Test
    void firstFrameAuditedWithEmptyContent() throws Exception {
        // 逐帧出站审计：首帧占位空内容，deltaBytes=0、位点 0→0
        when(pipeline.process(any(), any())).thenAnswer(inv ->
                IngestOutcome.accepted(inv.getArgument(1), "1-1", false));
        adapter.handleMessage(bot, msgFrame("r-6", "m-6"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        transport.ackSentContaining("aibot_respond_msg", 0);
        verify(streamFrameAudit, timeout(2000)).record(eq("demo"), anyString(), eq("r-6"),
                eq(StreamFrameAudit.TYPE_FIRST), eq(0), eq(0L), eq(0L),
                eq(true), anyLong(), isNull(), eq(0));
    }

    @Test
    void degradedBusyFrameAuditedByBytes() throws Exception {
        // 逐帧出站审计：降级繁忙终帧按字节数记录（无位点语义）
        degradedState.markRedisDown("test");
        when(pipeline.process(any(), any())).thenReturn(IngestOutcome.accepted("mid-9", "wal:1:1", true));
        adapter.handleMessage(bot, msgFrame("r-7", "m-7"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        transport.ackSentContaining("aibot_respond_msg", 0);
        verify(streamFrameAudit, timeout(2000)).record(eq("demo"), eq("mid-9"), eq("r-7"),
                eq(StreamFrameAudit.TYPE_BUSY),
                org.mockito.ArgumentMatchers.intThat(d -> d > 0), isNull(), isNull(),
                eq(true), anyLong(), isNull(), eq(0));
    }

    @Test
    void interceptedWithPromptPushesTextRespond() throws Exception {
        when(pipeline.process(any(), any())).thenReturn(
                IngestOutcome.intercepted(InterceptReason.RATE_LIMITED, RateLevel.USER, "繁忙提示"));
        adapter.handleMessage(bot, msgFrame("r-3", "m-3"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        String frame = transport.sentJsonContaining("aibot_respond_msg");
        assertTrue(frame.contains("繁忙提示"));
        assertTrue(frame.contains("\"msgtype\":\"text\""));
    }

    @Test
    void silentInterceptionPushesNothing() throws Exception {
        when(pipeline.process(any(), any())).thenReturn(
                IngestOutcome.intercepted(InterceptReason.DUPLICATED, null, null));
        adapter.handleMessage(bot, msgFrame("r-4", "m-4"));
        sleep(200);
        assertTrue(transport.sent.isEmpty(), "去重/类型过滤/防重放：静默不推帧");
    }

    @Test
    void walWriteFailurePushesNothingAndSwallows() throws Exception {
        when(pipeline.process(any(), any())).thenThrow(new RelayException(ErrorCode.WAL_WRITE_FAILED, "磁盘满"));
        adapter.handleMessage(bot, msgFrame("r-5", "m-5"));   // 不上抛
        sleep(200);
        assertTrue(transport.sent.isEmpty(), "落盘失败不得推任何应答帧");
    }

    @Test
    void nonStreamingAcceptedPushesNothing() throws Exception {
        bot = new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.LONGCONN, "bot-1", "sec", "http://wb", "key",
                Set.of("text"), false, null, Map.of(), Map.of(), true);
        when(pipeline.process(any(), any())).thenReturn(IngestOutcome.accepted("mid-7", "1-1", false));
        adapter.handleMessage(bot, msgFrame("r-6", "m-6"));
        sleep(200);
        assertTrue(transport.sent.isEmpty(), "非流式 bot 对齐 webhook 空应答");
    }

    @Test
    void enterChatWithWelcomeTemplateRepliesImmediately() throws Exception {
        bot = longconnBot(Map.of("welcome", "你好，我是机器人"));
        adapter.handleEvent(bot, eventFrame("r-7", "enter_chat"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_welcome_msg") != null);
        assertTrue(transport.sentJsonContaining("aibot_respond_welcome_msg").contains("你好，我是机器人"));
    }

    @Test
    void enterChatFallsBackToBuiltinWelcomeWhenUnconfigured() throws Exception {
        // 三级回落（bot → yaml → 内置兜底）：未配置也回内置默认欢迎语
        adapter.handleEvent(bot, eventFrame("r-8", "enter_chat"));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_welcome_msg") != null);
        assertTrue(transport.sentJsonContaining("机器人助手") != null, "回内置兜底欢迎文案");
    }

    @Test
    void otherEventsIgnored() throws Exception {
        adapter.handleEvent(bot, eventFrame("r-9", "feedback_event"));
        sleep(200);
        assertTrue(transport.sent.isEmpty());
    }

    @Test
    void firstFrameRetriedWhenRegistryNotReadyUntilConnectionAppears() throws Exception {
        // Pod 启动窗口竞态：注册表未就绪气泡不弃——有限次延迟重试，连接就绪即挂上，
        // 否则该消息无流可挂、后续 send 永远 846608
        WsConnectionRegistry emptyRegistry = new WsConnectionRegistry();
        LongConnIngestAdapter startupAdapter = newAdapter(emptyRegistry, new AuditLogger(true));
        startupAdapter.firstFrameRetryDelayMillis = 50;
        when(pipeline.process(any(), any())).thenAnswer(inv ->
                IngestOutcome.accepted(inv.getArgument(1), "1-1", false));
        startupAdapter.handleMessage(bot, msgFrame("r-a", "m-a"));
        sleep(120);   // 首试+重试均在无连接状态（不得静默放弃后直接成功）
        assertTrue(transport.sent.isEmpty(), "无连接期不发帧");
        // 滚动完成：连接注册，下一次重试挂上气泡并注册推送清单
        emptyRegistry.register("demo", WsTestSupport.subscribedConnection(
                transport, new WsTestSupport.FakeTiming(), new WsTestSupport.RecordingCallback()));
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("aibot_respond_msg") != null);
        transport.ackSentContaining("aibot_respond_msg", 0);
        verify(streamPusher, timeout(2000)).register(anyString(),
                org.mockito.ArgumentMatchers.eq("demo"), org.mockito.ArgumentMatchers.eq("r-a"));
    }

    @Test
    void firstFrameGivesUpAfterAttemptsWithPushFailAudit() throws Exception {
        // 重试耗尽：审计 push_fail 留痕（无气泡流的 send 846608 兜底=验证侧待验项，此处保证可见性）
        AuditLogger auditLogger = org.mockito.Mockito.mock(AuditLogger.class);
        LongConnIngestAdapter lonelyAdapter = newAdapter(new WsConnectionRegistry(), auditLogger);
        lonelyAdapter.firstFrameRetryDelayMillis = 20;   // 5 次 ≈ 80ms
        when(pipeline.process(any(), any())).thenAnswer(inv ->
                IngestOutcome.accepted(inv.getArgument(1), "1-1", false));
        lonelyAdapter.handleMessage(bot, msgFrame("r-b", "m-b"));
        verify(auditLogger, timeout(2000)).log(org.mockito.ArgumentMatchers.argThat(ev ->
                "push_fail".equals(ev.getResult())
                        && ev.getContext() != null && "first".equals(ev.getContext().get("type"))));
        assertTrue(transport.sent.isEmpty(), "始终无连接：零帧");
        verify(streamPusher, never()).register(anyString(), anyString(), anyString());
    }

    // ------------------------------------------------------------------

    /** 以指定注册表/审计器构建适配器（其余依赖同 setUp） */
    private LongConnIngestAdapter newAdapter(WsConnectionRegistry registry, AuditLogger auditLogger) {
        return new LongConnIngestAdapter(new SmartBotNormalizer(), pipeline, streamSessionManager,
                streamPusher, registry, new PromptTemplates(new RelayProperties()), degradedState,
                auditLogger, new RelayMetrics(new SimpleMeterRegistry()), archiveRecorder,
                streamFrameAudit);
    }

    private static BotRuntimeConfig longconnBot(Map<String, String> prompts) {
        return new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.LONGCONN, "bot-1", "sec", "http://wb", "key",
                Set.of("text"), true, null, Map.of(), prompts, true);
    }

    private static WsFrame msgFrame(String reqId, String msgid) throws Exception {
        String body = """
                {"msgid":"%s","chatid":"oc_1","chattype":"group","from":{"userid":"u-1"},
                 "msgtype":"text","text":{"content":"hi"},"create_time":1700000000}
                """.formatted(msgid);
        return new WsFrame(WsFrames.CMD_MSG_CALLBACK, reqId, MAPPER.readTree(body), null, null);
    }

    private static WsFrame eventFrame(String reqId, String eventType) throws Exception {
        String body = """
                {"msgid":"ev-1","create_time":1700000000,"msgtype":"event",
                 "event":{"eventtype":"%s"}}
                """.formatted(eventType);
        return new WsFrame(WsFrames.CMD_EVENT_CALLBACK, reqId, MAPPER.readTree(body), null, null);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
