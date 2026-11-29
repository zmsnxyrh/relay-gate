package com.relaygate.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.queue.RedisMessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * WAL 重放器：后台每 30s 探测（PING + 试写）→
 * 恢复后逐条「查 delivered 标记 → 入队 → 成功后 SET relay:delivered:{botKey}:{msgid}（TTL 10min）」；
 * 重放防双投用独立 delivered 键（与入站去重键分离，v2.1）；文件删除纪律（v2.11 步骤 19 定稿）：
 * <b>文件全行终结（扫描到 EOF 且无驻留行）后即删除</b>——活动文件经 writer {@link WalWriter#sealCurrent()}
 * 封存切换后删（封存前先关句柄，不击穿「不得删 writer 持有句柄的文件」孤儿 inode 纪律）。
 * delivered 键 TTL 10min 只是「置位前崩溃」的短窗保护（过期重放重复由 agent 幂等兜底），
 * <b>不是长期防双投</b>——长期防双投靠文件删除。中途崩溃文件保留、重启整个重放；另承担高水位低水位恢复直写探测。
 *
 * <p><b>全链路回归①（2026-11-24）滞留重放与增量读取</b>：旧实现「首行撞 halted bot 即整文件中止 +
 * 每 30s {@code Files.readAllLines} 整读全部文件」——通宵实测 WAL 滞留 446 万条/61 文件单调不降，
 * halt 期间每轮纯 IO/GC 空转（整读 ~64MB/文件）。现改为：
 * ① <b>按行驻留</b>：halt（或背压预算耗尽）的 bot 行跳过不入队、留文件（enqueue 落 WAL 是
 * 「复制」不是「移动」，照常入队 = 行数翻倍膨胀——v2.11 防膨胀理由不变），其他 bot 行照常重放；
 * ② <b>增量读取</b>：每文件记录已扫描字节位与驻留区间，本轮只读「新尾部 + 含已恢复 bot 的驻留段」，
 * 驻留段之间的已终结行不再重读（不依赖 delivered TTL，无过期重投_dup 波）；
 * ③ <b>背压预算</b>：每 bot 每轮 XADD 配额 = 高水位余量（留头部余量），重放不得把流冲回高水位——
 * 消除「每轮冲到再触停写 → viaWal 复制 → 中止」的旧循环；
 * ④ <b>滞留快照跳过</b>：全部驻留 bot 仍滞留且无新字节时整文件零 IO 跳过。
 * 驻留 bot 恢复（低水位探测 resume / 积压消化预算回充）后下一轮自动续放。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WalReplayer {

    /** 探测键（试写用，短 TTL） */
    static final String PROBE_KEY = "relay:hwm:probe";

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** WAL 写入器 */
    private final WalWriter walWriter;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 入队（复用其 XADD/HWM/降级语义） */
    private final RedisMessageProducer producer;

    /** bot 配置注册中心（低水位探测遍历） */
    private final com.relaygate.config.BotConfigRegistry botConfigRegistry;

    /** 审计 */
    private final AuditLogger auditLogger;

    /** 指标 */
    private final RelayMetrics metrics;

    /** 每文件重放进度（增量读取 + 驻留区间记账，全链路回归①；进程内状态——重启丢失即全量重扫，语义同旧实现） */
    private final ConcurrentHashMap<String, FileProgress> progress = new ConcurrentHashMap<>();

    /** 探测+重放主循环（间隔 = relay.wal.replay-probe-interval-seconds，默认 30s；键名/单位与 RelayProperties 对齐） */
    @Scheduled(fixedDelayString = "${relay.wal.replay-probe-interval-seconds:30}s",
            scheduler = com.relaygate.config.SchedulingDomains.QUEUE)
    public void probeAndReplay() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.WAL_PROBE);
        if (!degradedState.isRedisHealthy()) {
            if (!probeRedis()) {
                return;
            }
            degradedState.markRedisUp();
        }
        replayWalFiles();
    }

    /** 低水位恢复：每 5s 对启用 bot 探测，积压低于低水位即恢复直写 */
    @Scheduled(fixedDelay = 5000, scheduler = com.relaygate.config.SchedulingDomains.QUEUE)
    public void resumeHaltedBots() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.WAL_LOWWATER);
        if (!degradedState.isRedisHealthy()) {
            return;
        }
        for (var bot : botConfigRegistry.enabledBots()) {
            try {
                resumeBot(bot.botKey());
            } catch (Exception e) {
                log.debug("低水位探测异常 botKey={}: {}", bot.botKey(), e.getMessage());
            }
        }
    }

    /** 探测：PING + 试写 */
    private boolean probeRedis() {
        try {
            String pong = redisTemplate.execute(
                    (org.springframework.data.redis.core.RedisCallback<String>) connection -> connection.ping());
            redisTemplate.opsForValue().set(PROBE_KEY,
                    String.valueOf(System.currentTimeMillis()), Duration.ofSeconds(10));
            redisTemplate.delete(PROBE_KEY);
            return "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            log.debug("Redis 探测失败（继续降级）: {}", e.getMessage());
            return false;
        }
    }

    /** 恢复指定 bot 直写（仅当积压低于低水位）；顺带发布积压 gauge（告警用） */
    private void resumeBot(String botKey) {
        long len = producer.streamLength(botKey);
        metrics.backlog(botKey, len);
        if (len >= 0 && len < producer.lowWatermark() && producer.isHalted(botKey)) {
            producer.resume(botKey);
            log.info("bot={} 积压 {} 低于低水位 {}，恢复直写", botKey, len, producer.lowWatermark());
            auditLogger.log(AuditEvent.builder()
                    .action(AuditAction.ACK.getCode())
                    .result("hwm_resume")
                    .botKey(botKey)
                    .context(Map.of("xlen", String.valueOf(len)))
                    .build());
        }
    }

    /** 重放全部 WAL 文件（旧 → 新；Redis 故障中止本轮——进度已按行推进，下轮续读） */
    private void replayWalFiles() {
        Path dir = walWriter.dir();
        if (dir == null) {
            return;
        }
        TreeSet<Path> files = listWalFiles(dir);
        // 进度表瘦身：文件已消失（删除/手工清理）的条目同步清除
        Set<String> names = new HashSet<>();
        for (Path f : files) {
            names.add(f.getFileName().toString());
        }
        progress.keySet().retainAll(names);

        Map<String, Boolean> stalledCache = new ConcurrentHashMap<>();
        Map<String, Long> budgetCache = new ConcurrentHashMap<>();
        long totalReplayed = 0;
        for (Path file : files) {
            long replayed;
            try {
                replayed = replayFile(file, stalledCache, budgetCache);
            } catch (IOException e) {
                log.error("WAL 文件读取失败（保留待下轮）{}: {}", file, e.getMessage());
                return;
            }
            if (replayed < 0) {
                // 本轮中止（Redis 中途故障）：已终结行进度保留，下轮从断点续读
                return;
            }
            totalReplayed += replayed;
        }
        if (totalReplayed > 0) {
            metrics.count("relay_wal_replay_total");
            log.info("WAL 重放完成 {} 条", totalReplayed);
        }
    }

    /** 本轮该 bot 是否「滞留」（halt 中 / 背压预算耗尽）。结果本轮内缓存（预算只减不增，halt 解除下轮生效） */
    private boolean isStalledThisRound(String botKey, Map<String, Boolean> stalledCache,
                                       Map<String, Long> budgetCache) {
        return stalledCache.computeIfAbsent(botKey, k -> {
            if (producer.isHalted(k)) {
                budgetCache.put(k, 0L);
                return true;
            }
            long hwm = producer.highWatermark();
            if (hwm <= 0) {
                return false;   // 未配置/退化环境（含单测 mock）：仅按 halt 判定
            }
            long len = producer.streamLength(k);
            long budget = len < 0
                    ? 0   // XLEN 不可判（Redis 异常）按零预算驻留，保守不冲
                    : Math.max(0, hwm - len - Math.max(1, hwm / 20));   // 留 5% 头部余量，重放不触回高水位
            budgetCache.put(k, budget);
            return budget <= 0;
        });
    }

    /** 预算扣减（XADD 成功后）：耗尽即转滞留，后续行驻留 */
    private void consumeBudget(String botKey, Map<String, Boolean> stalledCache,
                               Map<String, Long> budgetCache) {
        Long budget = budgetCache.get(botKey);
        if (budget == null) {
            return;   // 未启用预算判定的环境
        }
        long rest = budget - 1;
        budgetCache.put(botKey, rest);
        if (rest <= 0) {
            stalledCache.put(botKey, Boolean.TRUE);
        }
    }

    /**
     * 重放单文件（增量）：从上次扫描位续读；halt/预算耗尽的行「驻留」跳过，其 bot 恢复后
     * 下一轮续放；全文件终结（扫到 EOF 且无驻留）后删除——活动文件先经 writer 封存切换再删。
     *
     * @return 本轮实际 XADD 条数；-1 = Redis 故障中止本轮（未提交的扫描进度丢弃，已入队行
     *         由 delivered 键幂等覆盖）
     */
    private long replayFile(Path file, Map<String, Boolean> stalledCache,
                            Map<String, Long> budgetCache) throws IOException {
        String name = file.getFileName().toString();
        FileProgress prog = progress.computeIfAbsent(name, k -> new FileProgress());
        long size = Files.size(file);
        if (prog.scanned > size) {
            // 文件被截断/替换（异常形态）：进度重置全量重扫
            prog = new FileProgress();
            progress.put(name, prog);
            size = Files.size(file);
        }

        // 段计算：待逐行处理的旧驻留段（含已解除滞留的 bot）+ 新尾部（恒有，可为空）
        boolean anyParkedRevived = false;
        List<ParkedRange> liveRanges = new ArrayList<>();
        List<long[]> processSegments = new ArrayList<>();
        for (ParkedRange r : prog.parked) {
            boolean revived = r.bots.stream().anyMatch(b -> !isStalledThisRound(b, stalledCache, budgetCache));
            if (revived) {
                anyParkedRevived = true;
                processSegments.add(new long[]{r.start, r.end});
            } else {
                liveRanges.add(r);
            }
        }

        long replayed = 0;
        long maxPos = prog.scanned;
        List<ParkedRange> finalParked;
        if (size > prog.scanned || anyParkedRevived) {
            processSegments.add(new long[]{prog.scanned, Long.MAX_VALUE});
            long parkedLines = 0;
            Set<String> parkedBots = new HashSet<>();
            List<ParkedRange> reParked = new ArrayList<>();
            // 逐段独立开流：BufferedReader 有预读缓冲，跨段复用同一流会令段间 skip 与逻辑读位错位
            for (long[] seg : processSegments) {
                long pos = seg[0];
                try (BufferedReader reader = openAt(file, pos)) {
                    String line;
                    while (pos < seg[1] && (line = reader.readLine()) != null) {
                        long lineEnd = pos + utf8Length(line) + 1;   // writer 恒以 \n 终结
                        UnifiedMessage msg = null;
                        if (!line.isBlank()) {
                            WalEntry entry = parseEntry(line);
                            if (entry == null) {
                                auditLogger.log(AuditEvent.builder()
                                        .action(AuditAction.WAL_REPLAY.getCode())
                                        .result("bad_line")
                                        .context(Map.of("file", name, "offset", String.valueOf(pos)))
                                        .build());
                            } else {
                                msg = entry.message();
                            }
                        }
                        if (msg == null) {
                            pos = lineEnd;   // 空行/坏行：终结（原 readAllLines 轮次口径不变）
                            continue;
                        }
                        try {
                            // 防双投：delivered 键存在则跳过（与入站去重键分离，v2.1）。
                            // TTL 10min 只是崩溃窗保护，长期防双投靠文件删除与段位记账（类注释）
                            if (Boolean.TRUE.equals(
                                    redisTemplate.hasKey(RedisKeys.delivered(msg.botKey(), msg.msgId())))) {
                                pos = lineEnd;   // 已投递（上轮中止前已入队行）：幂等跳过，终结
                                continue;
                            }
                            if (isStalledThisRound(msg.botKey(), stalledCache, budgetCache)) {
                                park(reParked, pos, lineEnd, msg.botKey());
                                parkedLines++;
                                parkedBots.add(msg.botKey());
                                pos = lineEnd;   // 驻留：不入队（防膨胀），行留文件待恢复后续放
                                continue;
                            }
                            var result = producer.enqueue(msg);
                            if (result.viaWal()) {
                                // 竞态进入停写/降级：消息已安全复制落新 WAL 行（后续轮次处理）；原行驻留不重复投
                                stalledCache.put(msg.botKey(), Boolean.TRUE);
                                park(reParked, pos, lineEnd, msg.botKey());
                                parkedLines++;
                                parkedBots.add(msg.botKey());
                                pos = lineEnd;
                                continue;
                            }
                            // XADD 成功：置 delivered（置位前崩溃 → TTL 过期重放重复 → agent 幂等兜底）
                            redisTemplate.opsForValue().set(
                                    RedisKeys.delivered(msg.botKey(), msg.msgId()), "1", Duration.ofMinutes(10));
                            consumeBudget(msg.botKey(), stalledCache, budgetCache);
                            replayed++;
                            pos = lineEnd;
                        } catch (Exception e) {
                            // Redis 中途故障：中止本轮（进度不提交），下轮从断点续读
                            return abortRound(name, msg, e);
                        }
                    }
                    maxPos = Math.max(maxPos, pos);
                }
            }

            // 正常完成才提交进度（中止轮丢弃：已入队行下轮靠 delivered 键幂等跳过）
            finalParked = new ArrayList<>(liveRanges);
            finalParked.addAll(reParked);
            finalParked.sort(Comparator.comparingLong(r -> r.start));
            prog.scanned = maxPos;
            prog.parked.clear();
            prog.parked.addAll(finalParked);
            if (parkedLines > 0) {
                // 滞留聚合审计（替代旧「整文件中止」单条 hwm_wait；每文件每轮至多一条，防刷屏）
                auditLogger.log(AuditEvent.builder()
                        .action(AuditAction.WAL_REPLAY.getCode())
                        .result("hwm_wait")
                        .context(Map.of("file", name,
                                "parked", String.valueOf(parkedLines),
                                "bots", String.join(",", parkedBots)))
                        .build());
            }
        } else {
            // 全员滞留且无新字节：零 IO 跳过——仍走终态判定（删除）
            finalParked = prog.parked;
        }

        // 终态判定：扫到 EOF 且无驻留 → 删除（活动文件先封存切换，孤儿 inode 纪律）
        if (finalParked.isEmpty() && maxPos >= Files.size(file)) {
            if (name.equals(walWriter.currentFileName())) {
                if (Files.size(file) == 0) {
                    return replayed;   // 空活动文件不封存（防每 30s 空转开新文件）
                }
                Path sealed = walWriter.sealCurrent();
                if (sealed == null) {
                    return replayed;   // writer 通道空档：下轮再封存
                }
                // 封存切换后补放读后新增行（封存件不可再增长，递归一轮即终判）
                long extra = replayFile(sealed, stalledCache, budgetCache);
                return extra < 0 ? replayed : replayed + extra;
            }
            // 封存文件：全终结 → 删除；积压扣减=文件全部非空行（S1 修复②口径，一次离盘无双扣）
            long nonBlank = countNonBlankLines(file);
            Files.deleteIfExists(file);
            walWriter.replayed(nonBlank);
            progress.remove(name);
            return replayed;
        }
        return replayed;
    }

    /** Redis 故障中止本轮（审计留痕 + 降级标记；未提交扫描进度） */
    private long abortRound(String file, UnifiedMessage msg, Exception cause) {
        degradedState.markRedisDown("重放入队失败: " + cause.getMessage());
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.WAL_REPLAY.getCode())
                .result("abort")
                .botKey(msg.botKey())
                .msgId(msg.msgId())
                .messageId(msg.messageId())
                .context(Map.of("file", file))
                .build());
        return -1;
    }

    /** 驻留一行（合并与前一行相邻的驻留段；bots 记账供恢复判定） */
    private static void park(List<ParkedRange> ranges, long start, long end, String botKey) {
        if (!ranges.isEmpty()) {
            ParkedRange last = ranges.get(ranges.size() - 1);
            if (last.end == start) {
                last.end = end;
                last.bots.add(botKey);
                return;
            }
        }
        ParkedRange r = new ParkedRange();
        r.start = start;
        r.end = end;
        r.bots.add(botKey);
        ranges.add(r);
    }

    /** 列出 WAL 文件（文件名定长零填充，字典序即数值序 → TreeSet 天然旧→新） */
    private static TreeSet<Path> listWalFiles(Path dir) {
        TreeSet<Path> files = new TreeSet<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "wal-*.log")) {
            stream.forEach(files::add);
        } catch (IOException e) {
            log.warn("WAL 目录扫描失败 {}: {}", dir, e.getMessage());
        }
        return files;
    }

    /** 解析单行（坏行返回 null） */
    private static WalEntry parseEntry(String line) {
        try {
            return MAPPER.readValue(line, WalEntry.class);
        } catch (Exception e) {
            return null;
        }
    }

    /** 打开文件并定位到指定字节位（段扫描入口；每段独立开流，规避 reader 预读错位） */
    private static BufferedReader openAt(Path file, long offset) throws IOException {
        InputStream raw = Files.newInputStream(file);
        skipFully(raw, offset);
        return new BufferedReader(new InputStreamReader(raw, StandardCharsets.UTF_8));
    }

    /** 跳满 n 字节（InputStream.skip 可能短跳，循环补齐） */
    private static void skipFully(InputStream in, long n) throws IOException {
        long remain = n;
        while (remain > 0) {
            long skipped = in.skip(remain);
            if (skipped <= 0) {
                if (in.read() == -1) {
                    return;   // EOF（文件短于预期，防御）
                }
                remain--;
            } else {
                remain -= skipped;
            }
        }
    }

    /** 行 UTF-8 字节数（偏移记账用；不含换行符） */
    private static int utf8Length(String line) {
        return line.getBytes(StandardCharsets.UTF_8).length;
    }

    /** 非空行计数（删除轮积压扣减口径，与 writer.init 扫描一致） */
    private static long countNonBlankLines(Path file) throws IOException {
        long count = 0;
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    count++;
                }
            }
        }
        return count;
    }

    /** 单文件扫描进度：已扫描字节位（含驻留段）+ 驻留区间清单（进程内，重启即全量重扫） */
    static final class FileProgress {
        long scanned;
        final List<ParkedRange> parked = new ArrayList<>();
    }

    /** 驻留区间 [start, end)：其内行属 halt/预算耗尽的 bot，恢复后续放；bots 供恢复判定 */
    static final class ParkedRange {
        long start;
        long end;
        final Set<String> bots = new HashSet<>();
    }
}
