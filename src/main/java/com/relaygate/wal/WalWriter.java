package com.relaygate.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.Optional;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * WAL 写入器：JSONL + 每条 force() 落盘 + 按 64MB 滚动。
 *
 * <p>多实例各写各的盘（PV），恢复后各重放各的（天然分片零协调）。
 * 写失败（磁盘满等）抛 WAL_WRITE_FAILED——调用方回 500 不 ACK，交给企微重试（三道保险第三道）。</p>
 *
 * <p><b>P4 ③（2026-11-24）虚拟线程 carrier 钉死修复 + 组提交 fsync</b>：
 * 旧实现 append 为 {@code synchronized} 且锁内 channel.force——JDK 21 虚拟线程进 synchronized
 * 即钉死 carrier，降级/高水位窗内全部入站并发走 WAL append，fsync 抖动时 carrier 池被钉满，
 * 入站整体停摆（P4 通宵实测每 5min 慢消费窗 ~13 万条 10s 超时）。现改为：
 * ① 互斥改 {@link ReentrantLock}——等待锁的虚拟线程正常 unmount（仅持锁者+flusher 占 carrier）；
 * ② 组提交 fsync——写入与落盘解耦：并发 append 的字节一并写入后，仅需一轮 force；
 * 后续等待者发现 {@code flushedLine} 已覆盖本行即返回（批量落盘摊薄 fsync 抖动），
 * force 期间放锁不阻塞其他写者。</p>
 */
@Slf4j
@Component
public class WalWriter {

    /** WAL 文件名模式：wal-000042.log */
    private static final Pattern FILE_NAME = Pattern.compile("wal-(\\d{6})\\.log");

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 配置 */
    private final RelayProperties relayProperties;

    /** 指标出口 */
    private final RelayMetrics metrics;

    /** 写互斥锁（P4 ③：替代 synchronized，虚拟线程等待不钉 carrier） */
    private final ReentrantLock lock = new ReentrantLock();

    /** flushedLine 推进通知（组提交等待者） */
    private final Condition flushedCond = lock.newCondition();

    /** WAL 目录 */
    private Path dir;

    /** 当前写入通道（flusher 在锁外 force，快照于锁内；isWritable 无锁读 → volatile 保可见性） */
    private volatile FileChannel channel;

    /** 当前文件序号（重放线程经 currentFileName() 读取，volatile 保可见性） */
    private volatile long currentFileSeq;

    /** 全局行号（跨文件递增；重启后扫文件续接；仅持锁路径写入）。append 先占号后写字节，
     *  占号与落字节之间隔着一个 rollIfNeeded——故落盘水位只认 {@link #writtenLine} */
    private long lineCounter;

    /** 已写字节行号水位：≤ 此值的行字节均已写入通道（仅锁内读写；区别于占号 lineCounter） */
    private long writtenLine;

    /** 已落盘行号水位：≤ 此值的行均已 force（组提交判据；仅锁内读写） */
    private long flushedLine;

    /** 是否有线程正在锁外执行 force（仅锁内读写） */
    private boolean flushing;

    /** 追加行数（未重放积压观测；append 与 replayed 跨线程读写，volatile 保可见性） */
    private volatile long pendingLines;

    /** 最近一次写入是否失败（就绪探针「WAL 可写」判据） */
    private volatile boolean lastWriteFailed;

    public WalWriter(RelayProperties relayProperties, RelayMetrics metrics) {
        this.relayProperties = relayProperties;
        this.metrics = metrics;
    }

    /** 启动初始化：建目录、扫描既有文件续接行号/文件序号 */
    @PostConstruct
    void init() throws IOException {
        dir = Path.of(relayProperties.getWal().getDir());
        Files.createDirectories(dir);
        long maxSeq = 0;
        long lines = 0;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "wal-*.log")) {
            for (Path p : stream) {
                Matcher m = FILE_NAME.matcher(p.getFileName().toString());
                if (m.matches()) {
                    maxSeq = Math.max(maxSeq, Long.parseLong(m.group(1)));
                    // 非空行口径（容量修复②）：与重放删除轮扣减同口径——重放循环对空行 continue 不计数，
                    // init 若按物理行数计会高估积压；坏行（崩溃半行）两侧都计，删净即归零
                    lines += Files.lines(p).filter(l -> !l.isBlank()).count();
                }
            }
        }
        currentFileSeq = maxSeq + 1;
        lineCounter = lines;
        writtenLine = lines;
        flushedLine = lines;   // 既有文件早已落盘，新开通道无待刷行
        pendingLines = lines;
        metrics.walPending(pendingLines);
        openNewFile();
        log.info("WAL 初始化完成 dir={} 既有行数={} 下一文件序号={}", dir, lines, currentFileSeq);
    }

    /**
     * 追加一条消息（fsync 后返回行号 seq）。
     *
     * <p>组提交时序（P4 ③）：持锁写字节 → 参与组提交等待 flushedLine 覆盖本行——
     * 若已有 flusher 在途则 park 等待（虚拟线程正常 unmount）；否则自任 flusher，
     * <b>放锁</b>执行 channel.force（不阻塞其他写者），force 覆盖 target=lineCounter 快照，
     * 期间并入的并发写由下一轮 force 承接。等待中被中断按写失败处理（字节已写、
     * 持久性未确认——调用方 500 → 企微重试 → delivered 键/agent 幂等兜底）。</p>
     *
     * @param message 归一化消息
     * @return WAL seq（"wal:{fileSeq}:{line}"）
     * @throws RelayException WAL_WRITE_FAILED：写/落盘失败（磁盘满等）
     */
    public String append(UnifiedMessage message) {
        final WalEntry entry;
        lock.lock();
        try {
            entry = new WalEntry(++lineCounter, message);
            pendingLines++;
            try {
                byte[] json = (MAPPER.writeValueAsString(entry) + "\n").getBytes(StandardCharsets.UTF_8);
                rollIfNeeded(json.length);
                ByteBuffer buf = ByteBuffer.wrap(json);
                while (buf.hasRemaining()) {
                    channel.write(buf);   // FileChannel 不保证单次写全，循环写满
                }
                writtenLine = entry.line();   // 字节全部入通道后才推进写水位（fsync 判据）
            } catch (IOException e) {
                // 行号回退，防丢号；本次写失败向上抛 → 500 → 企微重试
                lineCounter--;
                pendingLines--;
                lastWriteFailed = true;
                throw new RelayException(ErrorCode.WAL_WRITE_FAILED, "WAL 写入失败 line=" + entry.line(), e);
            }
            awaitFlush(entry.line());
            lastWriteFailed = false;
            metrics.count("relay_wal_append_total");
            metrics.walPending(pendingLines);
            return "wal:" + currentFileSeq + ":" + entry.line();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 组提交等待：flushedLine 覆盖本行即返回；否则自任 flusher 在锁外 force 一轮。
     * 调用前提：已持锁；返回时仍持锁（锁外窗口仅在 force 本身）。
     */
    private void awaitFlush(long myLine) {
        while (flushedLine < myLine) {
            if (flushing) {
                try {
                    flushedCond.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RelayException(ErrorCode.WAL_WRITE_FAILED,
                            "WAL flush 等待被中断（字节已写、持久性未确认）line=" + myLine, e);
                }
                continue;
            }
            flushing = true;
            long target = writtenLine;          // 锁内快照：本批一并落盘的最大行号（只认已写字节，不含占号未写）
            FileChannel snapshot = channel;     // 锁内快照（期间滚动会换通道，CCE 回环重判）
            lock.unlock();
            Throwable failure = null;
            boolean rolledDuringForce = false;
            try {
                snapshot.force(false);
            } catch (ClosedChannelException e) {
                // 滚动/封存路径已持锁补 force 并关旧通道（flushedLine 已推进）——回环重判即可
                rolledDuringForce = true;
            } catch (IOException e) {
                failure = e;
            } catch (Throwable t) {
                failure = t;
            }
            lock.lock();
            if (failure == null && !rolledDuringForce) {
                flushedLine = Math.max(flushedLine, target);
            }
            flushing = false;
            flushedCond.signalAll();
            if (failure instanceof IOException ioe) {
                lastWriteFailed = true;
                throw new RelayException(ErrorCode.WAL_WRITE_FAILED, "WAL fsync 失败 line=" + myLine, ioe);
            }
            if (failure instanceof RuntimeException re) {
                lastWriteFailed = true;
                throw re;
            }
            if (failure instanceof Error er) {
                throw er;
            }
        }
    }

    /** WAL 是否可写（最近一次写入成功即视为可写；就绪探针判据） */
    public boolean isWritable() {
        return !lastWriteFailed && channel != null && channel.isOpen();
    }

    /** WAL 目录 */
    public Path dir() {
        return dir;
    }

    /** 当前打开的 WAL 文件名（重放器判定"活动文件不删"的依据） */
    public String currentFileName() {
        return String.format("wal-%06d.log", currentFileSeq);
    }

    /** 当前积压行数（观测） */
    public long pendingLines() {
        return pendingLines;
    }

    /**
     * 封存当前文件并切换到新文件（重放器专用：活动文件整文件重放完成后调用）。
     *
     * <p>背景（2026-11-18 Redis 全停演练实测，v2.11 步骤 19）：活动文件「只重放不删」依赖
     * delivered 键幂等，而 delivered TTL 仅 10min——TTL 一到重放器就重 XADD 同批消息，
     * 形成 600s 节奏的整夜死循环。根治=整文件完成后封存删除；封存切换与 append 同锁互斥，
     * 先关句柄再开新文件，不击穿「不得删除 writer 持有句柄的文件」纪律（孤儿 inode 事故）。</p>
     *
     * @return 封存文件路径（读后到封存间新增的行由调用方补放后删除）；channel 未开时返回 null
     */
    public Path sealCurrent() throws IOException {
        lock.lock();
        try {
            if (channel == null || !channel.isOpen()) {
                return null;
            }
            Path sealed = dir.resolve(currentFileName());
            forcePendingLocked();   // close 不保证落盘：滚动前把未 fsync 行补齐
            channel.close();
            currentFileSeq++;
            openNewFile();
            return sealed;
        } finally {
            lock.unlock();
        }
    }

    /** 重放离盘回调（容量修复②定稿口径：按<b>被删文件全部非空行</b>一次性扣减——含 delivered
     *  跳过行与坏行，防止文件删净后计数残留；调用点只在文件删除轮，文件删了不会再读，天然无双扣。
     *  与 v2.12 Bug A「按实际 XADD 扣减」防双扣语义同构：当时的双扣风险来自活动/封存两分支都扣，
     *  现收敛为单点）。与 append/sealCurrent 同锁：读-改-写无锁时与持锁 append 的自增交错会丢一次增减 */
    public void replayed(long lines) {
        lock.lock();
        try {
            pendingLines = Math.max(0, pendingLines - lines);
            metrics.walPending(pendingLines);
        } finally {
            lock.unlock();
        }
    }

    /** 持锁调用：把未落盘行补齐 fsync（滚动/封存关闭通道前必须——close 不保证落盘）。
     *  与锁外 flusher 对同一通道并发 force 安全（POSIX fsync 同 fd 幂等）。
     *  水位只推进到 writtenLine：roll 发生在「占号已 ++、字节未写」之间，
     *  用 lineCounter 会把未写字节谎报为已落盘（P4 ③ 实现期自查发现） */
    private void forcePendingLocked() throws IOException {
        if (flushedLine >= writtenLine) {
            return;
        }
        try {
            channel.force(false);
        } catch (ClosedChannelException e) {
            return;   // 持锁期间通道只可能被滚动/停机关闭（均持锁），防御性回环
        }
        flushedLine = Math.max(flushedLine, writtenLine);
    }

    /** 超过单文件上限滚动（含本次待写字节预判） */
    private void rollIfNeeded(int incomingBytes) throws IOException {
        if (channel.size() + incomingBytes <= relayProperties.getWal().getMaxFileSizeMb() * 1024L * 1024L) {
            return;
        }
        forcePendingLocked();
        channel.close();
        currentFileSeq++;
        openNewFile();
    }

    private void openNewFile() throws IOException {
        Path file = dir.resolve(String.format("wal-%06d.log", currentFileSeq));
        channel = FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        log.info("WAL 文件打开 {}", file);
    }

    /** 停机清理 */
    @PreDestroy
    void close() {
        lock.lock();
        try {
            if (channel != null && channel.isOpen()) {
                channel.force(false);
                channel.close();
            }
        } catch (IOException e) {
            log.warn("WAL 通道关闭失败（已尽力 fsync）: {}", e.getMessage());
        } finally {
            lock.unlock();
        }
    }
}
