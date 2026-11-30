package com.relaygate.archive;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ErrorCause;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * 归档搬运工：本地 archive*.jsonl
 * → ES _bulk（_id=eventId ULID，重投天然幂等无重复文档）→ confirmed 后推进/删除。
 *
 * <p><b>两类文件</b>：活跃文件（archive.jsonl，logback 正在写）——<b>内存偏移增量投递</b>
 * （每轮只投新增行，偏移确认后推进；重启偏移丢失→全量重投，ULID 幂等不丢不重）；封存历史文件
 * （logback 按天/大小自然滚动产生，mtime 停更 60s 视为封存不可变快照）——全量投，
 * <b>全部 confirmed 且无损坏行才删</b>（WAL「整文件完成才删」同款）。不主动触发 logback
 * rollover——外部调用会破坏 appender 输出流（实测 NPE）。</p>
 *
 * <p><b>半行/损坏行</b>：活跃文件遇损坏行停在行前（偏移不推进，下轮重读——崩溃瞬间半行极罕见，
 * 滞留由 lag 告警可见）；封存文件存在损坏行则整文件滞留人工介入（合规上宁滞留不静默丢数据）。</p>
 *
 * <p><b>ES 不可用</b>：滞留本地 + 指标（lag_files/lag_bytes/es_up）+ 告警，不重试风暴（下一
 * 周期再试）；恢复后从滞留处补投。<b>降级期（Redis 故障）归档照常</b>：与 Redis 无任何交互。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ArchiveShipper {

    /** 搬运/滞留指标名 */
    static final String METRIC_SHIPPED = "relay_archive_shipped_total";
    static final String METRIC_LAG_FILES = "relay_archive_shipment_lag_files";
    static final String METRIC_LAG_BYTES = "relay_archive_shipment_lag_bytes";
    static final String METRIC_ES_UP = "relay_archive_es_up";

    /** 月度索引名格式 */
    static final DateTimeFormatter MONTH_FORMAT = DateTimeFormatter.ofPattern("yyyy.MM", Locale.ROOT);

    /** 写入别名（置备脚本 50-relay-es-setup 同源） */
    static final String WRITE_ALIAS = "conversation-write";

    /** ILM 策略名（3 年保留，置备脚本同款） */
    static final String ILM_POLICY = "relay-archive-3y";

    /** logback 当前活跃文件名（增量投递，不删） */
    private static final String ACTIVE_FILE_NAME = "archive.jsonl";

    /** 封存判定阈值（毫秒）：历史文件 mtime 停更超此值视为不可变快照 */
    private static final long SEALED_AFTER_MILLIS = 60_000;

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final RelayProperties relayProperties;
    private final ElasticsearchClient esClient;
    private final RelayMetrics metrics;

    /** 别名就绪月戳（当月索引+conversation-write 就绪时的 yyyy.MM；null=未就绪）。按月比对重检：
     *  布尔缓存在 ES 长期健康时异常路径永不触发，跨月后新月索引永不置备、旧月索引静默吃进下月数据 */
    volatile String aliasReadyMonth;   // 包内可见：单测直接置月戳模拟跨月

    /** 活跃文件已投偏移（绝对路径→字节；重启丢失→全量重投，ULID 幂等） */
    private final Map<String, Long> shippedOffsets = new ConcurrentHashMap<>();

    @PostConstruct
    void registerGauges() {
        metrics.gauge(METRIC_LAG_FILES, () -> lagFileCount());
        metrics.gauge(METRIC_LAG_BYTES, () -> lagBytes());
        metrics.gauge(METRIC_ES_UP, () -> aliasReadyMonth != null ? 1 : 0);
    }

    /** 搬运主循环（每 5s，可配） */
    @Scheduled(fixedDelayString = "${relay.archive.ship-interval-millis:5000}",
            scheduler = com.relaygate.config.SchedulingDomains.ARCHIVE)
    public void ship() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.ARCHIVE_SHIP);
        try {
            ensureWriteAlias();
            Path dir = Path.of(relayProperties.getArchive().getDir());
            if (!Files.isDirectory(dir)) {
                return;
            }
            int batchSize = relayProperties.getArchive().getShipBatch();
            try (Stream<Path> stream = Files.list(dir)) {
                for (Path file : stream.filter(p -> p.getFileName().toString().endsWith(".jsonl"))
                        .sorted().toList()) {
                    if (ACTIVE_FILE_NAME.equals(file.getFileName().toString())) {
                        shipActiveIncrementally(file, batchSize);
                    } else {
                        shipSealedFully(file, batchSize);
                    }
                }
            }
        } catch (Exception e) {
            aliasReadyMonth = null;
            metrics.count(METRIC_SHIPPED, "result", "fail");
            log.debug("归档搬运周期异常（滞留本地，下轮再试）: {}", e.getMessage());
        }
    }

    /** 活跃文件增量投：偏移后的新完整行（UTF-8 整行解码，禁逐字节 char 强转——多字节中文会毁）→
     *  confirmed 推进偏移；尾部残串（写一半/无换行结尾）不投，偏移停在最后一个完整行尾 */
    private void shipActiveIncrementally(Path file, int batchSize) {
        String key = file.toAbsolutePath().toString();
        long offset = shippedOffsets.getOrDefault(key, 0L);
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "r")) {
            if (raf.length() < offset) {
                // logback 轮转：活跃文件被滚动改名、新 archive.jsonl 从 0 起——路径不变而偏移停在旧文件大小。
                // 复位到 0 全量重投（ULID 幂等不重复）；不复位则新文件须长过旧偏移才开投，且跨偏移点的行
                // 会按损坏行跳过，当天归档查询最长滞后一个轮转周期（天/100MB）——2026-11-25 评审实测发现
                offset = 0L;
                log.info("活跃归档文件短于已投偏移（判定 logback 轮转），偏移复位全量重投 {}", file);
            }
            raf.seek(offset);
            java.io.ByteArrayOutputStream pending = new java.io.ByteArrayOutputStream();
            List<String> lines = new ArrayList<>();
            long completeBytes = offset;
            long scanned = offset;
            int b;
            while ((b = raf.read()) != -1) {
                scanned++;
                if (b == '\n') {
                    if (pending.size() > 0) {
                        lines.add(pending.toString(StandardCharsets.UTF_8));
                        pending.reset();
                    }
                    completeBytes = scanned;
                } else {
                    pending.write(b);
                }
            }
            if (lines.isEmpty()) {
                return;
            }
            for (int from = 0; from < lines.size(); from += batchSize) {
                List<String> batch = lines.subList(from, Math.min(from + batchSize, lines.size()));
                if (shipBatch(file.getFileName().toString(), batch) < 0) {
                    return;   // 投递失败：偏移停在已确认处，下轮续投
                }
            }
            // 全批 confirmed：偏移推进到最后一个完整行尾
            shippedOffsets.put(key, completeBytes);
        } catch (Exception e) {
            log.debug("活跃归档文件增量读取异常（下轮重试）{}: {}", file, e.getMessage());
        }
    }

    /** 封存文件全量投：全部 confirmed 且无损坏行才删；投递失败/损坏滞留（lag 告警人工介入） */
    private void shipSealedFully(Path file, int batchSize) {
        try {
            if (Files.getLastModifiedTime(file).toMillis()
                    > System.currentTimeMillis() - SEALED_AFTER_MILLIS) {
                return;   // mtime 仍新：可能刚滚动，保守再等一轮（防读到写一半的极端交错）
            }
        } catch (IOException e) {
            return;
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.warn("归档文件读取失败（跳过本轮）{}: {}", file, e.getMessage());
            return;
        }
        List<String> valid = lines.stream().filter(l -> !l.isBlank()).toList();
        if (valid.isEmpty()) {
            deleteQuietly(file);
            return;
        }
        int corrupted = 0;
        for (int from = 0; from < valid.size(); from += batchSize) {
            List<String> batch = valid.subList(from, Math.min(from + batchSize, valid.size()));
            int result = shipBatch(file.getFileName().toString(), batch);
            if (result < 0) {
                return;   // 批次失败：保留整文件（含已投批——ULID 幂等重投无重复）
            }
            corrupted += result;
        }
        if (corrupted > 0) {
            log.warn("归档文件存在 {} 条损坏行（整文件滞留，lag 告警人工介入）{}", corrupted, file);
            return;
        }
        deleteQuietly(file);
        metrics.count(METRIC_SHIPPED, "result", "ok");
        log.info("归档文件搬运完成并删除 {}（{} 行）", file.getFileName(), valid.size());
    }

    /**
     * 一批 _bulk：eventId 作 _id + 行原文为 document；响应全 confirmed 才算成功。
     *
     * @return 损坏行数；-1 = 投递失败（保留重投）
     */
    private int shipBatch(String fileName, List<String> batch) {
        List<BulkOperation> operations = new ArrayList<>(batch.size());
        int corrupted = 0;
        for (String line : batch) {
            try {
                String eventId = MAPPER.readTree(line).path("eventId").asText("");
                if (eventId.isBlank()) {
                    log.warn("归档行缺 eventId（按损坏滞留）{}", fileName);
                    corrupted++;
                    continue;
                }
                Map<String, Object> document =
                        MAPPER.convertValue(MAPPER.readTree(line), Map.class);
                operations.add(BulkOperation.of(op -> op.index(
                        i -> i.id(eventId).document(document))));
            } catch (Exception e) {
                log.warn("归档行解析失败（按损坏滞留）{}: {}", fileName, e.getMessage());
                corrupted++;
            }
        }
        if (operations.isEmpty()) {
            return corrupted;
        }
        try {
            BulkRequest request = BulkRequest.of(
                    b -> b.index(WRITE_ALIAS).operations(operations));
            BulkResponse response = esClient.bulk(request);
            return verifyBulk(response, operations.size()) ? corrupted : -1;
        } catch (Exception e) {
            metrics.count(METRIC_SHIPPED, "result", "es_fail");
            log.debug("归档 _bulk 失败（滞留下轮重投）{}: {}", fileName, e.getMessage());
            return -1;
        }
    }

    /** bulk 响应校验：errors=false 且 item 数与投递数一致 */
    private boolean verifyBulk(BulkResponse response, int expected) {
        if (response.errors()) {
            ErrorCause first = response.items().stream()
                    .filter(i -> i.error() != null).map(BulkResponseItem::error).findFirst().orElse(null);
            log.warn("归档 _bulk 部分失败（保留重投，ULID 幂等）: {}",
                    first == null ? "?" : first.reason());
            return false;
        }
        return response.items().size() == expected;
    }

    /** 确保当月索引 + conversation-write 别名存在（幂等；失败置 es_up=0 并中止本轮搬运）。
     *  自建索引显式带置备模板同款 settings/mappings：此前裸建，
     *  模板后置/缺失时 replicas=1（单节点 yellow）、维度字段被动态映射成 text（term 过滤查空）。
     *  月切按月戳比对触发（见 aliasReadyMonth）。ES 实测：别名上出现第二个写索引时
     *  create/putAlias 整体 illegal_state_exception 拒绝，故须先摘旧月写标志再挂新月；
     *  摘→挂间隙写入失败滞留本地，下轮重试，ULID 幂等。
     *  ES client 的 Function 重载方法多为 final（mock 不可覆写，单测用显式请求对象重载） */
    void ensureWriteAlias() throws IOException {
        String monthly = "conversation-" + LocalDate.now(ZoneId.systemDefault()).format(MONTH_FORMAT);
        if (monthly.equals(aliasReadyMonth)) {
            return;
        }
        demoteOtherWriteIndices(monthly);
        boolean exists = esClient.indices().exists(
                co.elastic.clients.elasticsearch.indices.ExistsRequest.of(e -> e.index(monthly))).value();
        if (!exists) {
            esClient.indices().create(co.elastic.clients.elasticsearch.indices.CreateIndexRequest.of(
                    c -> c.index(monthly)
                            .settings(s -> s.numberOfReplicas("0")
                                    .lifecycle(l -> l.name(ILM_POLICY).rolloverAlias(WRITE_ALIAS)))
                            .mappings(templateMappings(ikAnalyzerAvailable()))
                            .aliases(WRITE_ALIAS, a -> a.isWriteIndex(true))));
        } else {
            // 已存在（置备脚本建）：别名可能未挂（防半置备），补挂幂等
            esClient.indices().putAlias(
                    co.elastic.clients.elasticsearch.indices.PutAliasRequest.of(
                            p -> p.index(monthly).name(WRITE_ALIAS).isWriteIndex(true)));
        }
        aliasReadyMonth = monthly;
    }

    /** 摘除写别名上非当月索引的写标志——ES 禁止别名双写索引（实测 illegal_state_exception），
     *  不摘则新月索引的 create/putAlias 整体被拒，搬运永久卡死 */
    private void demoteOtherWriteIndices(String monthly) throws IOException {
        if (!esClient.indices().exists(
                co.elastic.clients.elasticsearch.indices.ExistsRequest.of(e -> e.index(WRITE_ALIAS))).value()) {
            return;   // 首次置备：别名尚不存在，无可摘
        }
        var current = esClient.indices().getAlias(
                co.elastic.clients.elasticsearch.indices.GetAliasRequest.of(g -> g.name(WRITE_ALIAS)));
        for (var entry : current.result().entrySet()) {
            if (entry.getKey().equals(monthly)) {
                continue;
            }
            boolean holdsWrite = entry.getValue().aliases().values().stream()
                    .anyMatch(a -> Boolean.TRUE.equals(a.isWriteIndex()));
            if (holdsWrite) {
                esClient.indices().putAlias(
                        co.elastic.clients.elasticsearch.indices.PutAliasRequest.of(
                                p -> p.index(entry.getKey()).name(WRITE_ALIAS).isWriteIndex(false)));
                log.info("归档月切：旧月索引 {} 写标志摘除，写入切换 {}", entry.getKey(), monthly);
            }
        }
    }

    /** IK 分词器探测（置备脚本 _cat/plugins 的代码侧同款分支）：对 ik_max_word 一次 analyze，
     *  异常按无 IK 处理——vanilla ES 建索引带 ik 分析器会直接失败、连带中止整轮搬运，故须探测退化 */
    private boolean ikAnalyzerAvailable() {
        try {
            esClient.indices().analyze(co.elastic.clients.elasticsearch.indices.AnalyzeRequest.of(
                    a -> a.analyzer("ik_max_word").text("探测")));
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** 置备模板（50-relay-es-setup 步骤 2/5）同款 mappings：13 个 keyword 维度 + content 全文
     *  （IK 探测分支：ik_max_word/ik_smart 或 standard，keyword 子字段 256）+ ts/capturedAt
     *  epoch_millis + payload 不索引 */
    private static co.elastic.clients.elasticsearch._types.mapping.TypeMapping templateMappings(boolean ik) {
        return co.elastic.clients.elasticsearch._types.mapping.TypeMapping.of(m -> {
            for (String dim : new String[]{"eventId", "direction", "capturePoint", "channel", "botKey",
                    "corpId", "botType", "chatId", "userId", "msgId", "messageId", "msgType", "outcome"}) {
                m.properties(dim, p -> p.keyword(k -> k));
            }
            m.properties("content", p -> p.text(t -> {
                if (ik) {
                    t.analyzer("ik_max_word").searchAnalyzer("ik_smart");
                } else {
                    t.analyzer("standard").searchAnalyzer("standard");
                }
                return t.fields("keyword", f -> f.keyword(k -> k.ignoreAbove(256)));
            }));
            m.properties("ts", p -> p.date(d -> d.format("epoch_millis")));
            m.properties("capturedAt", p -> p.date(d -> d.format("epoch_millis")));
            m.properties("payload", p -> p.object(o -> o.enabled(false)));
            return m;
        });
    }

    /** 滞留文件数（活跃+封存全部——封存滞留>100 告警口径，活跃恒 1 个不误伤） */
    private long lagFileCount() {
        Path dir = Path.of(relayProperties.getArchive().getDir());
        try (Stream<Path> stream = Files.list(dir)) {
            return stream.filter(p -> p.getFileName().toString().endsWith(".jsonl")).count();
        } catch (Exception e) {
            return 0;
        }
    }

    /** 滞留字节数（未投递部分：封存全量 + 活跃文件的未投尾段） */
    private long lagBytes() {
        Path dir = Path.of(relayProperties.getArchive().getDir());
        long total = 0;
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path p : stream.filter(f -> f.getFileName().toString().endsWith(".jsonl")).toList()) {
                if (ACTIVE_FILE_NAME.equals(p.getFileName().toString())) {
                    total += Math.max(0, p.toFile().length()
                            - shippedOffsets.getOrDefault(p.toAbsolutePath().toString(), 0L));
                } else {
                    total += p.toFile().length();
                }
            }
        } catch (Exception e) {
            return 0;
        }
        return total;
    }

    private void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            log.warn("归档文件删除失败（下轮重投幂等）{}: {}", file, e.getMessage());
        }
    }
}
