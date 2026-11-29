package com.relaygate.wal;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.queue.RedisMessageProducer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * WAL 重放文件纪律回归测试（实测事故固化）：
 * ① 活动/封存文件整文件重放完成后均删除——活动文件经 writer sealCurrent 封存切换
 *    （先关句柄再删，防孤儿 inode 丢消息，2026-11-17 事故）；writer 当前持有的新文件保留；
 * ② 「只重放不删」是 2026-11-18 演练死循环根因（delivered TTL 10min 到期即重 XADD）——本用例组固化「完成即删」；
 * ③ delivered 键命中的行跳过入队（幂等拦截重复 XADD），长期防双投靠文件删除。
 */
class WalReplayerFileTest {

    /** 临时 WAL 目录 */
    @TempDir
    Path tempDir;

    /** Redis mock */
    private StringRedisTemplate redisTemplate;
    private ValueOperations<String, String> valueOps;

    /** 生产者 mock */
    private RedisMessageProducer producer;

    /** 空注册中心 */
    private final BotConfigRegistry emptyRegistry = new BotConfigRegistry() {
        @Override
        public Optional<BotRuntimeConfig> getBot(String botKey) {
            return Optional.empty();
        }

        @Override
        public Collection<BotRuntimeConfig> enabledBots() {
            return java.util.List.of();
        }

        @Override
        public boolean refreshNow() {
            return true;
        }
    };

    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        producer = mock(RedisMessageProducer.class);
        when(producer.enqueue(any(UnifiedMessage.class)))
                .thenReturn(new RedisMessageProducer.EnqueueResult(false, "1-1"));
    }

    private WalWriter newWriter() throws Exception {
        WalWriter writer = new WalWriter(props(), new RelayMetrics(new SimpleMeterRegistry()));
        writer.init();
        return writer;
    }

    private com.relaygate.config.RelayProperties props() {
        com.relaygate.config.RelayProperties properties = new com.relaygate.config.RelayProperties();
        properties.getWal().setDir(tempDir.toString());
        return properties;
    }

    private WalReplayer newReplayer(WalWriter writer) {
        return new WalReplayer(redisTemplate, writer,
                new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry())),
                producer, emptyRegistry, new AuditLogger(true),
                new RelayMetrics(new SimpleMeterRegistry()));
    }

    private UnifiedMessage msg(String msgId) {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user", "text",
                "内容", msgId, "mid-" + msgId, null, null, null, "raw", 1700000000L, null);
    }

    @Test
    void emptyActiveFileKeptWithoutSealChurn() throws Exception {
        // 全新启动（活动文件为空）→ 首个重放 tick：空文件不封存不删除（防每 30s 空转开新文件）
        WalWriter writer = newWriter();
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        newReplayer(writer).probeAndReplay();
        assertEquals("wal-000001.log", writer.currentFileName(), "空活动文件不封存（序号不推进）");
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")));
    }

    @Test
    void activeFileSealedAndDeletedAfterFullReplay() throws Exception {
        // 演练修复：活动文件整文件重放完成后经封存切换删除——
        // 旧纪律「只重放不删」+ delivered TTL 10min = 每 10min 过期重 XADD 死循环
        WalWriter writer = newWriter();
        writer.append(msg("m-1"));
        // 首查未投递（外层 XADD+置 delivered），封存件补放时 delivered 已命中（内层跳过）
        when(redisTemplate.hasKey(anyString())).thenReturn(false, true);
        newReplayer(writer).probeAndReplay();

        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")),
                "整文件完成后原文件删除（死循环根治）");
        assertTrue(Files.exists(tempDir.resolve("wal-000002.log")),
                "封存切换后 writer 持有新文件（孤儿 inode 纪律）");
        assertEquals("wal-000002.log", writer.currentFileName());
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertEquals(0, writer.pendingLines(), "积压观测随完成归零");
        // 二轮起：delivered 全命中 → 零 XADD，目录保持只剩新活动文件
        newReplayer(writer).probeAndReplay();
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        try (var listing = Files.list(tempDir)) {
            assertEquals(java.util.List.of("wal-000002.log"),
                    listing.map(p -> p.getFileName().toString()).sorted().toList(),
                    "WAL 目录保持为空（仅剩当前活动文件）");
        }
    }

    @Test
    void activeFileDeletedEvenWhenAllLinesDelivered() throws Exception {
        // delivered 已存在分支：全行被幂等拦截（零 XADD）文件同样必须删——
        // 演练场景正是「已全部投递过但文件残留」导致的 TTL 过期重放
        WalWriter writer = newWriter();
        writer.append(msg("m-dup-active"));
        when(redisTemplate.hasKey(anyString())).thenReturn(true);
        newReplayer(writer).probeAndReplay();
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")),
                "delivered 全命中同样完成即删");
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        verify(valueOps, never()).set(anyString(), anyString(), any(java.time.Duration.class));
        assertEquals(0, writer.pendingLines(),
                "delivered 全命中（零 XADD）文件删除后积压同样归零（S1 修复②主场景）");
    }

    @Test
    void sealedFileReplayedThenDeleted() throws Exception {
        // 会话 A 写入一条 → 退出；会话 B 启动后 A 的文件即为封存文件
        WalWriter first = newWriter();
        first.append(msg("m-seal"));
        first.close();
        WalWriter second = newWriter();
        assertEquals("wal-000002.log", second.currentFileName(), "启动开新文件=封存旧文件");

        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        newReplayer(second).probeAndReplay();

        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "封存文件重放完成后删除");
        assertTrue(Files.exists(tempDir.resolve("wal-000002.log")), "当前活动文件保留");
        ArgumentCaptor<UnifiedMessage> captor = ArgumentCaptor.forClass(UnifiedMessage.class);
        verify(producer).enqueue(captor.capture());
        assertEquals("m-seal", captor.getValue().msgId());
        verify(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        assertEquals(0, second.pendingLines(), "封存文件删除后积压归零");
    }

    @Test
    void deliveredLinesSkippedIdempotently() throws Exception {
        WalWriter first = newWriter();
        first.append(msg("m-dup"));
        first.close();
        WalWriter second = newWriter();
        // delivered 键已存在（此前重放成功/崩溃前已置位）
        when(redisTemplate.hasKey(anyString())).thenReturn(true);
        newReplayer(second).probeAndReplay();
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        verify(valueOps, never()).set(anyString(), anyString(), any(java.time.Duration.class));
        assertEquals(0, second.pendingLines(), "跳过行随文件删除离盘、计数归零（S1 修复②）");
    }

    @Test
    void redisFailureAbortsRoundAndKeepsFile() throws Exception {
        WalWriter first = newWriter();
        first.append(msg("m-fail"));
        first.close();
        WalWriter second = newWriter();
        when(redisTemplate.hasKey(anyString())).thenThrow(new RuntimeException("Unable to connect to Redis"));
        WalReplayer replayer = newReplayer(second);
        replayer.probeAndReplay();
        // Redis 异常：本轮中止，封存文件保留待下轮
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")));
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        Map<String, String> noBots = Map.of();
        assertTrue(noBots.isEmpty());
    }

    @Test
    void highWatermarkHaltParksLineWithoutRewrite() throws Exception {
        // Redis 恢复但 bot 积压超高水位：重放必须驻留不入队（全链路回归①：由整文件中止改按行驻留）——
        // 否则 enqueue 落 WAL 是「复制」不是「移动」，原行仍在 → 每轮行数翻倍的指数膨胀
        WalWriter writer = newWriter();
        writer.append(msg("m-hwm"));
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString())).thenReturn(true);
        newReplayer(writer).probeAndReplay();
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        verify(valueOps, never()).set(anyString(), anyString(), any(java.time.Duration.class));
        assertEquals(1, Files.lines(tempDir.resolve(writer.currentFileName())).count(),
                "原行保留、不翻写");
        assertEquals(1, writer.pendingLines(), "积压观测不消化（未重放）");
    }

    @Test
    void viaWalReenqueueParksLineWithoutDupSet() throws Exception {
        // 竞态窗口内被停写：enqueue 返回 viaWal=true → 该行驻留（复制行已落新 WAL），不置 delivered
        WalWriter writer = newWriter();
        writer.append(msg("m-rw"));
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString())).thenReturn(false);
        when(producer.enqueue(any(UnifiedMessage.class)))
                .thenReturn(new RedisMessageProducer.EnqueueResult(true, "wal:1:9"));
        newReplayer(writer).probeAndReplay();
        verify(producer).enqueue(any(UnifiedMessage.class));
        verify(valueOps, never()).set(anyString(), anyString(), any(java.time.Duration.class));
        assertEquals(1, Files.lines(tempDir.resolve(writer.currentFileName())).count());
        assertEquals(1, writer.pendingLines());
    }

    //
    // ---- 容量修复②：relay_wal_pending_lines 记账口径（2026-11-20）----
    //

    @Test
    void pendingLinesZeroAfterReplayWithDeliveredSkips() throws Exception {
        // S1 实测主场景：重启后 pendingLines 恒 3194 不归零——delivered 命中跳过的行
        // （早先中止轮重放置位，重启后消息经消费链正常投出）不计数，文件删净后计数永久残留。
        // 定稿口径：扣减=被删文件全部非空行（replayed + delivered 跳过 + 坏行），一次离盘
        WalWriter writer = newWriter();
        writer.append(msg("m-hit"));    // delivered 已置（崩溃前中止轮的 WalReplayer 置位）
        writer.append(msg("m-fresh"));  // 正常重放
        // 有状态 fake：预置 m-hit 的 delivered 键；重放过程 set 置位的键同样可见（封存件补放轮据此跳过）
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        deliveredKeys.add("relay:delivered:demo:m-hit");
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        when(redisTemplate.hasKey(anyString()))
                .thenAnswer(inv -> deliveredKeys.contains(inv.getArgument(0)));
        newReplayer(writer).probeAndReplay();
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "文件删净");
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertEquals(0, writer.pendingLines(),
                "delivered 跳过行不残留计数（gauge 归零，防误判 WAL 有积压）");
    }

    @Test
    void abortRoundKeepsPendingThenRecoveryRoundZeroes() throws Exception {
        // 验收①：高水位中止轮不扣减（文件保留）；恢复轮整文件完成后归零
        WalWriter writer = newWriter();
        writer.append(msg("m-hwm2"));
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString()))
                .thenReturn(true)    // 第一轮：高水位停写 → 中止
                .thenReturn(false);  // 第二轮：低水位恢复
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")), "中止轮文件保留");
        assertEquals(1, writer.pendingLines(), "中止轮不扣减（未离盘）");
        replayer.probeAndReplay();
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "恢复轮完成即删");
        assertEquals(0, writer.pendingLines(), "恢复轮整文件离盘后归零");
    }

    @Test
    void badAndBlankLinesLeaveNoResidueAfterDelete() throws Exception {
        // 验收②：崩溃半行（截断 JSONL 尾行）若不计入扣减，文件删净后永久残留；
        // 空/坏行与 init 扫描须同用「非空行」口径——本用例重启扫描含 1 好行+1 坏行+1 空行
        WalWriter first = newWriter();
        first.append(msg("m-ok"));
        first.close();
        // 手工追加坏行+空行（模拟崩溃截断；writer 正常路径不产出）
        Files.write(tempDir.resolve("wal-000001.log"),
                "{\"line\":99,\"broken\n\n".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                java.nio.file.StandardOpenOption.APPEND);
        WalWriter second = newWriter();   // 重启扫描：非空行 2（好+坏），空行不计
        assertEquals(2, second.pendingLines(), "init 扫描按非空行口径（空行不计）");
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        newReplayer(second).probeAndReplay();
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "含坏行文件同样完成即删（坏行已审计留痕）");
        assertEquals(0, second.pendingLines(), "坏行随文件删除离盘、计数归零不残留");
    }

    //
    // ---- 全链路回归①（2026-11-24）：按行驻留 + 增量读取 + 背压预算 ----
    //

    /** 指定 botKey 的消息（默认 msg() 固定 demo） */
    private UnifiedMessage msgOf(String botKey, String msgId) {
        return new UnifiedMessage(botKey, BotType.SMART, "ww", "chat", "user", "text",
                "内容", msgId, "mid-" + msgId, null, null, null, "raw", 1700000000L, null);
    }

    @Test
    void haltedBotParkedWhileOtherBotsReplayInSameRound() throws Exception {
        // 全链路回归① 核心验收：halt bot 的行驻留，其他 bot 的行照常重放——
        // 旧实现首行撞 halted 即整文件中止，全部 bot 陪葬（446 万条滞留的成因之一）
        WalWriter writer = newWriter();
        writer.append(msgOf("bot-a", "a-1"));   // 将驻留
        writer.append(msgOf("bot-b", "b-1"));   // 应照常入队
        writer.append(msgOf("bot-a", "a-2"));   // 将驻留（与 a-1 不相邻，验证区间记账）
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString()))
                .thenAnswer(inv -> "bot-a".equals(inv.getArgument(0)));

        newReplayer(writer).probeAndReplay();

        ArgumentCaptor<UnifiedMessage> captor = ArgumentCaptor.forClass(UnifiedMessage.class);
        verify(producer, times(1)).enqueue(captor.capture());
        assertEquals("bot-b", captor.getValue().botKey(), "仅未 halt 的 bot 入队");
        assertEquals(3, writer.pendingLines(), "文件未删（bot-a 行未终结），积压不动");
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")), "驻留行所在文件保留");
    }

    @Test
    void parkedLinesResumeAfterHaltReleaseWithoutRereadingTerminalGap() throws Exception {
        // 驻留 bot 恢复（下轮 isHalted=false）→ 驻留行续放入队、文件删除；
        // 段间已终结行（b-1）不重读：第二轮 hasKey 对 b-1 的键零调用（无 delivered TTL 依赖）
        WalWriter writer = newWriter();
        writer.append(msgOf("bot-a", "a-1"));
        writer.append(msgOf("bot-b", "b-1"));
        writer.append(msgOf("bot-a", "a-2"));
        when(producer.isHalted(anyString()))
                .thenAnswer(inv -> "bot-a".equals(inv.getArgument(0)) && firstRound.get());
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        java.util.concurrent.atomic.AtomicInteger hasKeyCalls = new java.util.concurrent.atomic.AtomicInteger();
        when(redisTemplate.hasKey(anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(0);
            if (!key.contains("bot-b")) {   // 只数 bot-a 的键（b-1 第二轮不得再查）
                if (!firstRound.get()) {
                    hasKeyCalls.incrementAndGet();
                }
            }
            return deliveredKeys.contains(key);
        });

        WalReplayer replayer = newReplayer(writer);
        firstRound.set(true);
        replayer.probeAndReplay();   // 第一轮：bot-a 驻留、bot-b 入队
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        firstRound.set(false);
        replayer.probeAndReplay();   // 第二轮：bot-a 恢复 → a-1/a-2 入队，文件删净

        verify(producer, times(3)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "恢复轮驻留行放净、文件删除");
        assertEquals(0, writer.pendingLines());
        assertEquals(2, hasKeyCalls.get(), "第二轮仅查 a-1/a-2 两行（b-1 已终结段字节跳过不重读）");
    }

    private final java.util.concurrent.atomic.AtomicBoolean firstRound =
            new java.util.concurrent.atomic.AtomicBoolean(true);

    @Test
    void sustainedHaltSkipsFileWithZeroRedisReads() throws Exception {
        // 全链路回归① 验收：halt 期间 sweep 不得反复整读——驻留且无新字节时文件零 IO 跳过
        // （旧实现每 30s readAllLines 整文件 + hasKey 逐行，IO/GC 尖刺）
        WalWriter writer = newWriter();
        writer.append(msg("m-park-1"));
        writer.append(msg("m-park-2"));
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString())).thenReturn(true);
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();
        org.mockito.Mockito.clearInvocations(redisTemplate);
        replayer.probeAndReplay();   // 仍 halt、无新字节
        verify(redisTemplate, never()).hasKey(anyString());
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        assertEquals(2, writer.pendingLines());
    }

    @Test
    void budgetExhaustedParksAndRefillsNextRound() throws Exception {
        // 全链路回归① 背压：预算 = 高水位余量（留头部余量）——XLEN 逼近高水位时驻留不冲；
        // 积压消化（XLEN 回落）后下轮预算回充续放。消除「每轮冲到再触停写→viaWal 复制→中止」循环
        WalWriter writer = newWriter();
        writer.append(msg("m-budget"));
        when(redisTemplate.hasKey(anyString())).thenReturn(false);
        when(producer.isHalted(anyString())).thenReturn(false);
        when(producer.highWatermark()).thenReturn(10L);
        when(producer.streamLength(anyString())).thenReturn(9L).thenReturn(0L);
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();   // 余量 1 - 头部余量 max(1,10/20)=1 → 预算 0 → 驻留
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        replayer.probeAndReplay();   // XLEN=0 → 预算 10-0-1=9 → 入队
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void abortRoundKeepsProgressResumesFromDeliveredBreakpoint() throws Exception {
        // Redis 中途故障中止本轮：已入队行靠 delivered 键在下轮幂等跳过（不重复 XADD），
        // 断点后的行续放——中止不得回退已完成行的语义（全链路回归① 与旧实现语义对齐验证）
        WalWriter writer = newWriter();
        writer.append(msg("m-done"));
        writer.append(msg("m-todo"));
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        java.util.concurrent.atomic.AtomicBoolean failOnce = new java.util.concurrent.atomic.AtomicBoolean(true);
        when(redisTemplate.hasKey(anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(0);
            if (key.endsWith("m-todo") && failOnce.getAndSet(false)) {
                throw new RuntimeException("Unable to connect to Redis");
            }
            return deliveredKeys.contains(key);
        });
        // 中止轮已 markRedisDown → 下轮先探测：PING 须通（否则探测失败跳过整轮，断点续读无从验证）
        org.mockito.Mockito.doReturn("PONG").when(redisTemplate)
                .execute(any(org.springframework.data.redis.core.RedisCallback.class));
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();   // m-done 入队后 m-todo 查询时 Redis 故障 → 中止
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")));
        replayer.probeAndReplay();   // 下轮：m-done delivered 命中跳过，m-todo 续放 → 删净
        verify(producer, times(2)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void budgetConsumedMidRoundParksRemainingLinesOfSameBot() throws Exception {
        // 全链路回归① 背压核心：预算逐行扣减——hwm=10、XLEN=3、头部余量 1 → 预算 6；
        // 8 行文件前 6 行入队后预算耗尽转滞留，同 bot 后续行同轮驻留（已入队不回滚）；
        // 下轮 XLEN 回落预算回充，剩余行放净（消除「每轮冲回高水位」旧循环）
        WalWriter writer = newWriter();
        for (int i = 1; i <= 8; i++) {
            writer.append(msg("m-b-" + i));
        }
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        when(redisTemplate.hasKey(anyString()))
                .thenAnswer(inv -> deliveredKeys.contains(inv.getArgument(0)));
        when(producer.isHalted(anyString())).thenReturn(false);
        when(producer.highWatermark()).thenReturn(10L);
        when(producer.streamLength(anyString())).thenReturn(3L).thenReturn(0L);
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();   // 预算 6：前 6 行入队，第 7/8 行驻留
        verify(producer, times(6)).enqueue(any(UnifiedMessage.class));
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")), "预算耗尽行驻留，文件保留");
        assertEquals(8, writer.pendingLines(), "积压观测不动（未离盘）");
        replayer.probeAndReplay();   // XLEN=0 → 预算 9：前 6 行 delivered 幂等跳过 + 2 行放净
        verify(producer, times(8)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "回充轮放净即删");
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void parkedRangePartialReviveReParksStillHaltedBot() throws Exception {
        // 全链路回归① 驻留段多 bot：相邻行分属 bot-a/bot-b 且双双 halt → 合并驻留段 bots={a,b}；
        // 下轮仅 bot-a 恢复 → 段整段重扫（anyMatch 即复活）：a 行入队、b 行再驻留成新窄段；
        // b 亦恢复后第三轮放净删文件——「跳过粒度=bot 行」而非「整文件陪葬」的直接验证
        WalWriter writer = newWriter();
        writer.append(msgOf("bot-a", "a-1"));
        writer.append(msgOf("bot-b", "b-1"));
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        when(redisTemplate.hasKey(anyString()))
                .thenAnswer(inv -> deliveredKeys.contains(inv.getArgument(0)));
        java.util.Set<String> halted = java.util.concurrent.ConcurrentHashMap.newKeySet();
        halted.add("bot-a");
        halted.add("bot-b");
        when(producer.isHalted(anyString())).thenAnswer(inv -> halted.contains(inv.getArgument(0)));
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();   // 双双驻留（相邻合并一段）
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        halted.remove("bot-a");
        replayer.probeAndReplay();   // 仅 a 恢复：a-1 入队、b-1 再驻留
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")), "b-1 仍驻留，文件保留");
        assertEquals(2, writer.pendingLines());
        halted.remove("bot-b");
        replayer.probeAndReplay();   // b 亦恢复：b-1 放净 → 删
        verify(producer, times(2)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void unknownStreamLengthParksConservativelyUntilReadable() throws Exception {
        // 全链路回归① 异常口径：XLEN 返回 -1（Redis 异常不可判）→ 预算按 0 保守驻留不冲流；
        // XLEN 恢复可读后下轮正常放行——「查不清就驻留」不得变成「查不清就放行」
        WalWriter writer = newWriter();
        writer.append(msg("m-xl"));
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        when(redisTemplate.hasKey(anyString()))
                .thenAnswer(inv -> deliveredKeys.contains(inv.getArgument(0)));
        when(producer.isHalted(anyString())).thenReturn(false);
        when(producer.highWatermark()).thenReturn(10L);
        when(producer.streamLength(anyString())).thenReturn(-1L).thenReturn(0L);
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        assertTrue(Files.exists(tempDir.resolve("wal-000001.log")), "XLEN 不可判：驻留保守不冲");
        replayer.probeAndReplay();
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void newBytesWhileHaltedJoinParkIncrementallyThenReplayAllOnRevive() throws Exception {
        // 全链路回归① 增量读取生产形态：halt 期间 writer 持续追加（enqueue 落 WAL 是复制不是移动）——
        // 每轮只读新尾部（旧驻留段零重读），新行同样驻留；恢复后驻留段+新尾部一次放净删文件
        WalWriter writer = newWriter();
        writer.append(msgOf("bot-a", "a-1"));
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        java.util.concurrent.atomic.AtomicInteger round = new java.util.concurrent.atomic.AtomicInteger(1);
        when(redisTemplate.hasKey(anyString())).thenAnswer(inv -> {
            if (round.get() == 2) {
                round.incrementAndGet();   // 第二轮只允许一次 hasKey（仅 a-2 新尾部；a-1 旧驻留段不重读）
            }
            return deliveredKeys.contains(inv.getArgument(0));
        });
        java.util.Set<String> halted = java.util.concurrent.ConcurrentHashMap.newKeySet();
        halted.add("bot-a");
        when(producer.isHalted(anyString())).thenAnswer(inv -> halted.contains(inv.getArgument(0)));
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();              // a-1 驻留
        writer.append(msgOf("bot-a", "a-2"));   // halt 期间新字节
        round.set(2);
        replayer.probeAndReplay();              // 只读新尾部：a-2 也驻留；a-1 段零重读
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        assertEquals(2, writer.pendingLines());
        assertEquals(3, round.get(), "第二轮仅 1 次 hasKey（a-1 旧段不重读，增量只碰新尾部）");
        halted.remove("bot-a");
        replayer.probeAndReplay();              // 恢复：a-1（旧驻留段）+ a-2（新驻留段）一次放净
        verify(producer, times(2)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")));
        assertEquals(0, writer.pendingLines());
    }

    @Test
    void truncatedFileResetsProgressAndFullRescans() throws Exception {
        // 防御分支：文件被截断/替换（scanned > 当前 size）→ 进度重置全量重扫，
        // 不得按失效偏移漏读或抛错（异常形态：手工清理/外部替换活动文件）
        WalWriter writer = newWriter();
        writer.append(msgOf("bot-a", "a-1"));
        writer.append(msgOf("bot-a", "a-2"));
        writer.append(msgOf("bot-a", "a-3"));
        java.util.Set<String> halted = java.util.concurrent.ConcurrentHashMap.newKeySet();
        halted.add("bot-a");
        when(producer.isHalted(anyString())).thenAnswer(inv -> halted.contains(inv.getArgument(0)));
        java.util.Set<String> deliveredKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        org.mockito.Mockito.doAnswer(inv -> {
            deliveredKeys.add(inv.getArgument(0));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any(java.time.Duration.class));
        when(redisTemplate.hasKey(anyString()))
                .thenAnswer(inv -> deliveredKeys.contains(inv.getArgument(0)));
        WalReplayer replayer = newReplayer(writer);
        replayer.probeAndReplay();   // 三行驻留，scanned=整文件
        verify(producer, never()).enqueue(any(UnifiedMessage.class));
        // 截断为仅剩首行（原行原文，长度必小于原三行文件）
        java.util.List<String> lines = Files.readAllLines(tempDir.resolve("wal-000001.log"));
        Files.write(tempDir.resolve("wal-000001.log"), lines.get(0).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        halted.remove("bot-a");
        replayer.probeAndReplay();   // scanned > size → 重置全量重扫 → 唯一行入队删净
        verify(producer, times(1)).enqueue(any(UnifiedMessage.class));
        assertFalse(Files.exists(tempDir.resolve("wal-000001.log")), "重扫后唯一行放净即删");
        // 注：pendingLines 基线=init 扫描 3 行、删除仅扣实际 1 行（外部截断属异常形态，计数不归零是预期）
    }
}
