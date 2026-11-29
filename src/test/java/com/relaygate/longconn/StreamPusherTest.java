package com.relaygate.longconn;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.common.prompt.PromptTemplates;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.config.RelayProperties;
import com.relaygate.queue.MessageIdIndex;
import com.relaygate.stream.StreamSessionManager;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 长连接流式推送器单测（fake 时钟/会话）：3s 节流合并、finish 单帧直发（全量=定稿）、
 * 10min 强制收尾（按出生时刻）、推送失败不 advance、降级开始繁忙终帧清清单
 * ；v2.9——finalAck 证实、终帧 3 连败 orphan 墓碑护栏、
 * 接管认领（含 finish=1 无 finalAck 重认领）、clearActive 按 botKey；
 * 平台 stream 帧为**全量替换**语义（E5 三实验定谳，与腾讯云接入指南一致）：
 * 刷新/finish 帧均送缓冲全量、空缓冲与过期会话不推帧（空串=清空气泡，E5c）、
 * 单帧超限截前 20KB 强制收尾（截断尾部）。
 */
@ExtendWith(MockitoExtension.class)
class StreamPusherTest {

    @Mock
    private StreamSessionManager streamSessionManager;

    @Mock
    private BotConfigRegistry botConfigRegistry;

    @Mock
    private MessageIdIndex messageIdIndex;

    /** 归档记录器 mock */
    @org.mockito.Mock
    private com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 逐帧出站审计 mock */
    @Mock
    private StreamFrameAudit streamFrameAudit;

    private WsConnectionRegistry registry;

    private WsTestSupport.FakeTransport transport;

    private DegradedState degradedState;

    private RelayProperties properties;

    private final AtomicLong clockMillis = new AtomicLong(1_000_000);

    private StreamPusher pusher;

    @BeforeEach
    void setUp() {
        transport = new WsTestSupport.FakeTransport();
        registry = new WsConnectionRegistry();
        registry.register("demo", WsTestSupport.subscribedConnection(
                transport, new WsTestSupport.FakeTiming(), new WsTestSupport.RecordingCallback()));
        degradedState = new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
        properties = new RelayProperties();
        properties.getLongconn().setPushThrottleMillis(3000);
        properties.getLongconn().setSessionMaxDurationSeconds(600);
        pusher = new StreamPusher(streamSessionManager, registry, botConfigRegistry, properties,
                new PromptTemplates(new RelayProperties()), degradedState,
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()), messageIdIndex,
                archiveRecorder, streamFrameAudit);
        pusher.clock = clockMillis::get;
        pusher.registerDegradeListener();
        lenient().when(botConfigRegistry.getBot("demo")).thenReturn(Optional.of(bot()));
    }

    @Test
    void firstRefreshPushesImmediatelyThenAdvances() {
        pusher.register("mid-1", "demo", "req-1");
        stagePeek("mid-1", "abc", 0, false);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        assertTrue(transport.lastSent().contains("abc"), "刷新帧携带缓冲全量（首拍全量=当拍新增）");
        transport.ackSentContaining("\"finish\":false", 0);
        verify(streamSessionManager).advance("mid-1", 3);
    }

    @Test
    void refreshThrottledThenPushesAccumulatedFullContent() {
        pusher.register("mid-2", "demo", "req-1");
        stagePeek("mid-2", "abc", 0, false);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        transport.ackSentContaining("\"finish\":false", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 1);

        // 节流窗内（<3s）有新内容：不推（合并），下轮一拍送**累积全量**
        stagePeek("mid-2", "abcdef", 3, false);
        clockMillis.addAndGet(1000);
        transport.sent.clear();
        pusher.tick();
        assertTrue(transport.sent.isEmpty(), "节流窗内不得推刷新帧（配额保护）");

        clockMillis.addAndGet(2500);   // 累计 3.5s ≥ 3s
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        String frame = transport.sentJsonContaining("\"finish\":false");
        assertTrue(frame.contains("\"content\":\"abcdef\""), "每拍送缓冲全量（替换语义，非增量片段）: " + frame);
        transport.ackSentContaining("\"finish\":false", 0);
        verify(streamSessionManager).advance("mid-2", 6);
    }

    @Test
    void finishPushedAsFullContentFrameAndRemovesSession() {
        pusher.register("mid-3", "demo", "req-1");
        stagePeek("mid-3", "完整回答", 6, true);   // 前 2 字已推（sentLen=6B）
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        String frame = transport.sentJsonContaining("\"finish\":true");
        assertTrue(frame.contains("\"content\":\"完整回答\""), "finish 拍送缓冲全量定稿（替换语义，非尾片）: " + frame);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
    }

    @Test
    void finishWithoutNewContentStillPushesFullNotEmptyFrame() {
        // 有内容会话空闲收尾（idle_finish 置 finish=1、无新内容）：终帧仍送全量——
        // 严禁空串
        pusher.register("mid-21", "demo", "req-1");
        stagePeek("mid-21", "已全部推过的内容", 24, true);   // sentLen=全量长度（8 字×3B），无新内容
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        assertTrue(transport.sentJsonContaining("\"finish\":true").contains("已全部推过的内容"),
                "无新内容的 finish 也送全量（废除空终帧分支）");
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
    }

    @Test
    void emptyBufferFinishClosesWithoutFrame() {
        // 空缓冲收尾（idle_finish 空会话/拦截孤儿）：不推帧——空串 finish=清空气泡（E5c）；
        // 出清单+置收口证实（防接管重认领）
        pusher.register("mid-22", "demo", "req-1");
        stagePeek("mid-22", "", 0, true);
        pusher.tick();
        sleep(200);
        assertTrue(transport.sent.isEmpty(), "空缓冲不得推空串终帧（清空气泡，E5c 实锤）");
        assertEquals(0, pusher.activeCount(), "空收尾出清单");
        verify(streamSessionManager).markFinalAck("mid-22", "1");
    }

    @Test
    void oversizedFullContentCappedHeadAndForceFinished() {
        // 全量超官方上限：截**前** 12B 强制收尾（替换语义截断尾部；归档仍取完整缓冲）
        pusher.register("mid-20", "demo", "req-1");
        properties.getLongconn().setStreamContentMaxBytes(12);   // 12B 上限
        stagePeek("mid-20", "0123456789abcdefghij", 0, false);   // 20B 全量
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        String frame = transport.sentJsonContaining("\"finish\":true");
        assertTrue(frame.contains("\"content\":\"0123456789ab\""), "截前保留头段（替换语义截断尾部）: " + frame);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        org.mockito.Mockito.verify(archiveRecorder).recordStreamFinish(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("mid-20"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("0123456789abcdefghij"),
                org.mockito.ArgumentMatchers.eq("cap_finish"));
    }

    @Test
    void sessionForceFinishedAtTenMinutes() {
        pusher.register("mid-4", "demo", "req-1");
        stagePeek("mid-4", "长内容", 0, false);
        clockMillis.addAndGet(601_000);   // 超平台 10min 硬限
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        assertTrue(transport.sentJsonContaining("\"finish\":true").contains("长内容"));
    }

    @Test
    void pushFailureKeepsSessionWithoutAdvance() {
        pusher.register("mid-5", "demo", "req-1");
        stagePeek("mid-5", "x", 0, false);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        transport.ackSentContaining("\"finish\":false", 400);   // 平台拒绝
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        sleep(200);
        assertEquals(1, pusher.activeCount(), "推送失败保留会话下轮重试");
        verify(streamSessionManager, never()).advance(anyString(), anyLong());
    }

    @Test
    void expiredSessionDroppedWithoutEmptyFrame() {
        // 会话过期/TTL：不推空终帧（空=清空气泡，E5c）——出清单，气泡由平台硬限处理
        pusher.register("mid-6", "demo", "req-1");
        when(streamSessionManager.peek("mid-6")).thenReturn(StreamSessionManager.PeekResult.expired());
        pusher.tick();
        sleep(200);
        assertTrue(transport.sent.isEmpty(), "过期会话不得推空终帧");
        assertEquals(0, pusher.activeCount());
    }

    @Test
    void degradedStartPushesBusyFinalFramesAndClearsActive() {
        pusher.register("mid-7", "demo", "req-1");
        pusher.register("mid-8", "demo", "req-2");
        degradedState.markRedisDown("test");   // 触发降级监听 → 在途会话即时收口
        assertEquals(0, pusher.activeCount());
        WsTestSupport.awaitTrue(() -> transport.sent.stream()
                .filter(s -> s.contains("\"finish\":true") && s.contains("使用人数较多")).count() >= 2);
    }

    @Test
    void finalizeSuccessArchivesFullContent() {
        // v2.7  出·流式终态：终帧 ack 成功归档（内容=会话全量，空终帧时归档全量非空串）
        pusher.register("mid-19", "demo", "req-1");
        stagePeek("mid-19", "完整回复全文", 0, true);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        org.mockito.Mockito.verify(archiveRecorder).recordStreamFinish(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("mid-19"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq("完整回复全文"),
                org.mockito.ArgumentMatchers.eq("finish"));
    }

    // ------------------------------------------------------------------
    // 40008 回归 §七.6：逐帧出站审计（ws_stream_frame）——type/字节/位点推进/ack 可还原

    @Test
    void refreshFrameAuditedWithSentLenAdvance() {
        pusher.register("mid-30", "demo", "req-30");
        stagePeek("mid-30", "abc", 0, false);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        transport.ackSentContaining("\"finish\":false", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 1);
        verify(streamFrameAudit).record(eq("demo"), eq("mid-30"), eq("req-30"),
                eq(StreamFrameAudit.TYPE_REFRESH), eq(3), eq(0L), eq(3L),
                eq(true), anyLong(), isNull(), eq(0));
    }

    @Test
    void refreshFailAuditedWithoutAdvance() {
        pusher.register("mid-31", "demo", "req-31");
        stagePeek("mid-31", "x", 0, false);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        transport.ackSentContaining("\"finish\":false", 400);   // 平台拒绝
        verify(streamFrameAudit, org.mockito.Mockito.timeout(2000)).record(eq("demo"), eq("mid-31"),
                eq("req-31"), eq(StreamFrameAudit.TYPE_REFRESH), eq(1), eq(0L), eq(0L),
                eq(false), anyLong(),
                org.mockito.ArgumentMatchers.argThat(e -> e != null && e.startsWith("errcode=400")),
                eq(0));
    }

    @Test
    void finishFullFrameAuditedWithSiteAdvance() {
        pusher.register("mid-32", "demo", "req-32");
        stagePeek("mid-32", "完整回答", 6, true);   // 前 2 字已推（sentLen=6B），finish 送全量 12B
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        verify(streamFrameAudit).record(eq("demo"), eq("mid-32"), eq("req-32"),
                eq(StreamFrameAudit.TYPE_FINISH), eq(12), eq(6L), eq(18L),
                eq(true), anyLong(), isNull(), eq(0));
    }

    @Test
    void capFinishAuditedWithDroppedBytes() {
        // 截前收尾：deltaBytes=截后字节、droppedBytes=丢弃的尾段（乱码对照按字节还原的关键位）
        pusher.register("mid-33", "demo", "req-33");
        properties.getLongconn().setStreamContentMaxBytes(12);
        stagePeek("mid-33", "0123456789abcdefghij", 0, false);   // 20B 全量 → 截前 12B、丢尾 8B
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        verify(streamFrameAudit).record(eq("demo"), eq("mid-33"), eq("req-33"),
                eq(StreamFrameAudit.TYPE_CAP_FINISH), eq(12), eq(0L), eq(12L),
                eq(true), anyLong(), isNull(), eq(8));
    }

    @Test
    void degradedBusyFrameAudited() {
        pusher.register("mid-34", "demo", "req-34");
        degradedState.markRedisDown("test");
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        verify(streamFrameAudit, org.mockito.Mockito.timeout(2000)).record(eq("demo"), eq("mid-34"),
                eq("req-34"), eq(StreamFrameAudit.TYPE_BUSY), org.mockito.ArgumentMatchers.intThat(d -> d > 0),
                isNull(), isNull(), eq(true), anyLong(), isNull(), eq(0));
    }

    // ------------------------------------------------------------------
    // v2.9：finalAck 证实 / 护栏① orphan 墓碑 / 接管认领 / clearActive

    @Test
    void finalAckWrittenOnFinalizeSuccess() {
        pusher.register("mid-10", "demo", "req-1");
        stagePeek("mid-10", "答完", 0, true);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        verify(streamSessionManager).markFinalAck("mid-10", "1");
    }

    @Test
    void finalizeFailThreeTimesDropsSessionWithOrphanTombstoneAndAudit() {
        // 护栏①：终帧连败 3 次 → 出清单 + orphan 墓碑（防后续切换重复认领）
        pusher.register("mid-11", "demo", "req-1");
        stagePeek("mid-11", "收不出去", 0, true);
        for (int round = 0; round < StreamPusher.FINAL_FAIL_LIMIT; round++) {
            pusher.tick();
            WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
            transport.ackSentContaining("\"finish\":true", 500);   // 平台持续拒绝（气泡已被掐断）
            transport.sent.clear();
        }
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
        verify(streamSessionManager).markFinalAck("mid-11", "orphan");
        assertEquals(0, pusher.activeCount(), "连败达上限出清单（不再永续重试）");
    }

    @Test
    void refreshFailureDoesNotTripFinalFailGuard() {
        // 护栏①边界：计数器仅终帧生效——refresh 失败任意次保持无限重推（内容未收尾不能弃）
        pusher.register("mid-12", "demo", "req-1");
        stagePeek("mid-12", "abc", 0, false);
        for (int i = 0; i < StreamPusher.FINAL_FAIL_LIMIT + 2; i++) {
            pusher.tick();
            WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
            transport.ackSentContaining("\"finish\":false", 500);
            transport.sent.clear();
            clockMillis.addAndGet(4000);   // 跳过节流窗
        }
        assertEquals(1, pusher.activeCount(), "refresh 失败不走护栏（保持重推自愈）");
        // 随后 finish 成功正常收口（计数从未被污染）
        stagePeek("mid-12", "abc完", 0, true);
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        transport.ackSentContaining("\"finish\":true", 0);
        WsTestSupport.awaitTrue(() -> pusher.activeCount() == 0);
    }

    @Test
    void adoptedOldSessionForceFinishedByBirthTimeNotRegistration() {
        // v2.9 终审：认领会话 bornAt=Redis createdAt（出生时刻）——10min 硬限按出生计时，
        // 认领重建不重置窗口（按注册时刻则会漏判：老会话被再养 10min、平台硬限先到）
        long bornAgo = 601_000;   // 出生已超 10min
        when(streamSessionManager.peek("mid-13"))
                .thenReturn(new StreamSessionManager.PeekResult(true, "老会话内容", 0, false, clockMillis.get() - bornAgo));
        when(messageIdIndex.loadBatch(List.of("mid-13")))
                .thenReturn(Map.of("mid-13", new MessageIdIndex.AdoptInfo("demo", "req-old")));
        doScanCandidates("mid-13", clockMillis.get() - bornAgo);
        pusher.adoptOrphanSessions("demo");
        assertEquals(1, pusher.activeCount());
        pusher.tick();   // 注册时刻是「现在」，但出生已超窗 → 立即 force_finish
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        assertTrue(transport.sentJsonContaining("\"finish\":true").contains("老会话内容"));
    }

    @Test
    void adoptRegistersOnlySessionsOwnedByAdoptedBotAndContinuesPush() {
        // 认领归属过滤（每 bot 恰一主不重不漏）：demo 的认领、他 bot 排除、无索引留日志不认领；
        // 认领后 tick 全量续推（替换语义：整段全量重发，断口内容自然补齐）
        when(streamSessionManager.peek("mid-14"))
                .thenReturn(new StreamSessionManager.PeekResult(true, "断点后续的新增内容", 12, false, 0));
        when(messageIdIndex.loadBatch(List.of("mid-14", "mid-15", "mid-16")))
                .thenReturn(Map.of(
                        "mid-14", new MessageIdIndex.AdoptInfo("demo", "req-a"),
                        "mid-15", new MessageIdIndex.AdoptInfo("other-bot", "req-b")));   // mid-16 无索引
        doScanCandidates("mid-14", 0L, "mid-15", 0L, "mid-16", 0L);
        pusher.adoptOrphanSessions("demo");
        assertEquals(1, pusher.activeCount(), "仅认领本 bot 会话（他 bot/无索引不认领）");
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":false") != null);
        String frame = transport.sentJsonContaining("\"finish\":false");
        assertTrue(frame.contains("\"content\":\"断点后续的新增内容\""), "认领后送缓冲全量（替换语义，断口由全量补齐）: " + frame);
        assertTrue(frame.contains("req-a"), "req_id 透传原会话寻址");
    }

    @Test
    void finishedWithoutFinalAckIsReadoptedAndFinalFrameResent() {
        // 护栏②认领口径（v2.9 三审盲区）：finish=1 且无 finalAck——旧主恰在 finish append 与
        // 终帧 ack 之间失主，重认领后 peek 到 finish=1 补发终帧（幂等，已被收口重推被拒由护栏①兜住）。
        // sentLen≥content（内容已全推、只缺终帧）→ 补发空内容终帧 + 原 req_id 寻址
        when(streamSessionManager.peek("mid-17"))
                .thenReturn(new StreamSessionManager.PeekResult(true, "已收尾内容", 18, true, 0));
        when(messageIdIndex.loadBatch(List.of("mid-17")))
                .thenReturn(Map.of("mid-17", new MessageIdIndex.AdoptInfo("demo", "req-c")));
        doScanCandidates("mid-17", 0L);
        pusher.adoptOrphanSessions("demo");
        assertEquals(1, pusher.activeCount());
        pusher.tick();
        WsTestSupport.awaitTrue(() -> transport.sentJsonContaining("\"finish\":true") != null);
        String frame = transport.sentJsonContaining("\"finish\":true");
        assertTrue(frame.contains("req-c"), "原 req_id 寻址补发终帧");
    }

    @Test
    void clearActiveOnlyDropsGivenBot() {
        pusher.register("mid-18", "demo", "req-1");
        assertEquals(0, pusher.clearActive("other-bot"), "他 bot 清空无效果");
        assertEquals(1, pusher.activeCount());
        assertEquals(1, pusher.clearActive("demo"), "清空返回清除数");
        assertEquals(0, pusher.activeCount());
    }

    /** 扫描候选注入：scanUnclosedSessions 直调 consumer（过滤逻辑归 manager，pusher 只认领） */
    private void doScanCandidates(Object... messageIdAndCreatedAt) {
        lenient().doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            var consumer = (java.util.function.BiConsumer<String, Long>) inv.getArgument(0);
            for (int i = 0; i < messageIdAndCreatedAt.length; i += 2) {
                consumer.accept((String) messageIdAndCreatedAt[i], (Long) messageIdAndCreatedAt[i + 1]);
            }
            return null;
        }).when(streamSessionManager).scanUnclosedSessions(any());
    }

    private void stagePeek(String messageId, String content, long sentLen, boolean finish) {
        when(streamSessionManager.peek(messageId))
                .thenReturn(new StreamSessionManager.PeekResult(true, content, sentLen, finish, 0));
    }

    private static BotRuntimeConfig bot() {
        return new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.LONGCONN, "bot-1", "sec", "http://wb", "key",
                Set.of("text"), true, null, Map.of(), Map.of(), true);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
