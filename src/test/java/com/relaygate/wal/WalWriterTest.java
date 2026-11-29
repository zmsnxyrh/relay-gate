package com.relaygate.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import com.relaygate.config.BotType;
import com.relaygate.core.model.UnifiedMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WAL 写入器单测（本地临时目录）：JSONL 行格式/滚动续号/重启行号续接。
 */
class WalWriterTest {

    /** Jackson */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 临时 WAL 目录 */
    @TempDir
    Path tempDir;

    /** 配置 */
    private RelayProperties properties;

    @BeforeEach
    void setUp() {
        properties = new RelayProperties();
        properties.getWal().setDir(tempDir.toString());
    }

    private WalWriter newWriter() throws Exception {
        WalWriter writer = new WalWriter(properties, new RelayMetrics(new SimpleMeterRegistry()));
        writer.init();
        return writer;
    }

    private UnifiedMessage msg(int i) {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user", "text",
                "内容-" + i, "m-" + i, "mid-" + i, null, null, null, "raw-" + i, 1700000000L, null);
    }

    @Test
    void appendWritesJsonlLineAndReturnsSeq() throws Exception {
        try (WalWriterCloser ignore = new WalWriterCloser(newWriter())) {
            String seq = ignore.writer.append(msg(1));
            assertTrue(seq.startsWith("wal:1:1"), "seq 应为 wal:文件序号:行号，实际 " + seq);
            List<String> lines = Files.readAllLines(tempDir.resolve("wal-000001.log"));
            assertEquals(1, lines.size());
            WalEntry entry = MAPPER.readValue(lines.get(0), WalEntry.class);
            assertEquals(1, entry.line());
            assertEquals("m-1", entry.message().msgId());
            assertEquals("raw-1", entry.message().raw());   // 恒存全量含 raw（v2.3 B1）
        }
    }

    @Test
    void rollsAtMaxFileSizeAndKeepsSeqMonotonic() throws Exception {
        properties.getWal().setMaxFileSizeMb(1);
        try (WalWriterCloser ignore = new WalWriterCloser(newWriter())) {
            // 每条 ~4KB（raw 撑大），300 条 ≈ 1.2MB → 至少滚动一次
            String big = "x".repeat(4000);
            String lastSeq = null;
            for (int i = 0; i < 300; i++) {
                UnifiedMessage m = new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user",
                        "text", big, "m-" + i, "mid-" + i, null, null, null, big, 1700000000L, null);
                lastSeq = ignore.writer.append(m);
            }
            assertTrue(walFileCount() >= 2, "应发生滚动，文件数 " + walFileCount());
            long lineNo = Long.parseLong(lastSeq.substring(lastSeq.lastIndexOf(':') + 1));
            assertEquals(300, lineNo, "行号跨文件递增");
            // 总行数守恒
            assertEquals(300, countTotalLines());
        }
    }

    @Test
    void restartResumesLineCounterAndFileSeq() throws Exception {
        WalWriter first = newWriter();
        first.append(msg(1));
        first.append(msg(2));
        first.close();
        // 模拟重启：行号续接、文件序号递增
        WalWriter second = newWriter();
        String seq = second.append(msg(3));
        assertTrue(seq.startsWith("wal:2:3"), "重启后续写 seq 应为 wal:2:3，实际 " + seq);
        second.close();
        assertEquals(3, countTotalLines());
    }

    @Test
    void concurrentAppendAndReplayedKeepPendingExact() throws Exception {
        // 竞态回归（2026-11-20 审核建议①）：append（持锁自增）与 replayed（原无锁读-改-写）
        // 并行交错会丢一次增减。先垫底 2000 行保证并行期间积压恒 >0（不触发 clamp 归零吞减），
        // 再并行 +1000 / -1000，终值恰 2000——任何一次丢失更新都会使终值漂移
        try (WalWriterCloser ignore = new WalWriterCloser(newWriter())) {
            for (int i = 0; i < 2000; i++) {
                ignore.writer.append(msg(i));
            }
            Thread appender = new Thread(() -> {
                for (int i = 2000; i < 3000; i++) {
                    ignore.writer.append(msg(i));
                }
            });
            Thread replayer = new Thread(() -> {
                for (int i = 0; i < 1000; i++) {
                    ignore.writer.replayed(1);
                }
            });
            appender.start();
            replayer.start();
            appender.join();
            replayer.join();
            assertEquals(2000, ignore.writer.pendingLines(),
                    "垫底 2000 后并行 +1000/-1000 终值恰 2000（无丢失更新）");
        }
    }

    @Test
    void concurrentAppendsAllDurablyFlushedGroupCommit() throws Exception {
        // P4 ③：多线程并发 append（锁竞争 + 组提交 fsync 交错）下——
        // 行号无重号、总行数守恒、全部行可见（返回即代表该行已 fsync，崩溃语义不回退）
        try (WalWriterCloser ignore = new WalWriterCloser(newWriter())) {
            int threads = 8;
            int perThread = 250;
            java.util.List<Thread> workers = new ArrayList<>();
            java.util.Set<String> seqs = java.util.concurrent.ConcurrentHashMap.newKeySet();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                Thread w = new Thread(() -> {
                    for (int i = 0; i < perThread; i++) {
                        seqs.add(ignore.writer.append(msg(tid * perThread + i)));
                    }
                });
                workers.add(w);
                w.start();
            }
            for (Thread w : workers) {
                w.join(30_000);
                assertFalse(w.isAlive(), "append 不得死锁（组提交等待/唤醒闭环）");
            }
            assertEquals(threads * perThread, seqs.size(), "seq 无重号（占号原子）");
            assertEquals(threads * perThread, countTotalLines(), "总行数守恒");
            assertEquals(threads * perThread, ignore.writer.pendingLines());
        }
    }

    private int walFileCount() throws Exception {
        try (DirectoryStream<Path> s = Files.newDirectoryStream(tempDir, "wal-*.log")) {
            int n = 0;
            for (Path ignored : s) {
                n++;
            }
            return n;
        }
    }

    private int countTotalLines() throws Exception {
        List<String> all = new ArrayList<>();
        try (DirectoryStream<Path> s = Files.newDirectoryStream(tempDir, "wal-*.log")) {
            for (Path p : s) {
                all.addAll(Files.readAllLines(p));
            }
        }
        return all.size();
    }

    /** try-with-resources 适配（WalWriter 的 close 是包私有 @PreDestroy） */
    private static final class WalWriterCloser implements AutoCloseable {
        final WalWriter writer;

        WalWriterCloser(WalWriter writer) {
            this.writer = writer;
        }

        @Override
        public void close() {
            writer.close();
        }
    }
}
