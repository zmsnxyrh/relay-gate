package com.relaygate.archive;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.indices.AnalyzeRequest;
import co.elastic.clients.elasticsearch.indices.CreateIndexRequest;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 归档搬运工单测：冷文件全 confirmed 才删 / ES 失败滞留重投 /
 * eventId 作 _id 幂等 / 半行损坏跳过不炸 / 别名缺失中止搬运。
 */
@ExtendWith(MockitoExtension.class)
class ArchiveShipperTest {

    @Mock
    private ElasticsearchClient esClient;

    @Mock
    private co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient indicesClient;

    @TempDir
    Path dir;

    private RelayProperties properties;

    private ArchiveShipper shipper;

    @BeforeEach
    void setUp() throws Exception {
        properties = new RelayProperties();
        properties.getArchive().setDir(dir.toString());
        properties.getArchive().setShipBatch(100);
        shipper = new ArchiveShipper(properties, esClient, new RelayMetrics(new SimpleMeterRegistry()));
        lenient().when(esClient.indices()).thenReturn(indicesClient);
        lenient().when(indicesClient.exists(any(
                        co.elastic.clients.elasticsearch.indices.ExistsRequest.class)))
                .thenReturn(new co.elastic.clients.transport.endpoints.BooleanResponse(true));
        lenient().when(indicesClient.getAlias(any(
                        co.elastic.clients.elasticsearch.indices.GetAliasRequest.class)))
                .thenReturn(co.elastic.clients.elasticsearch.indices.GetAliasResponse.of(
                        g -> g.result(java.util.Map.of())));
        // putAlias 返回值未被使用——mock 默认 null 即可，无需 stub
    }

    @Test
    void coldFileShippedAndDeletedOnlyWhenAllConfirmed() throws Exception {
        Path file = coldFile("archive.2026-11-19.0.jsonl", """
                {"eventId":"01HWTEST0000000000000000000000","direction":"in","content":"第一条"}
                {"eventId":"01HWTEST0000000000000000000001","direction":"out","content":"第二条"}
                """);
        when(esClient.bulk(any(BulkRequest.class)))
                .thenReturn(bulkOk(2));
        shipper.ship();
        assertFalse(Files.exists(file), "全部 confirmed 后删除文件");
        ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(esClient).bulk(captor.capture());
        List<co.elastic.clients.elasticsearch.core.bulk.BulkOperation> ops = captor.getValue().operations();
        assertEquals("01HWTEST0000000000000000000000", ops.get(0).index().id(), "eventId 作 _id（幂等键）");
        assertEquals("conversation-write", captor.getValue().index());
    }

    @Test
    void esFailureKeepsFileForRetry() throws Exception {
        Path file = coldFile("archive.2026-11-19.1.jsonl",
                "{\"eventId\":\"01HWTEST0000000000000000000002\",\"direction\":\"in\",\"content\":\"滞留\"}");
        when(esClient.bulk(any(BulkRequest.class)))
                .thenThrow(new java.io.IOException("es down"));
        shipper.ship();
        assertTrue(Files.exists(file), "ES 失败滞留本地（下轮重投，ULID 幂等）");
    }

    @Test
    void partialFailureKeepsFile() throws Exception {
        Path file = coldFile("archive.2026-11-19.2.jsonl", """
                {"eventId":"01HWTEST0000000000000000000003","direction":"in","content":"a"}
                {"eventId":"01HWTEST0000000000000000000004","direction":"in","content":"b"}
                """);
        when(esClient.bulk(any(BulkRequest.class)))
                .thenReturn(BulkResponse.of(r -> r.took(1).errors(true).items(List.of(
                        item("01HWTEST0000000000000000000003", 201),
                        item("01HWTEST0000000000000000000004", 429)))));
        shipper.ship();
        assertTrue(Files.exists(file), "部分失败保留整文件重投（已投批 ULID 幂等无重复）");
    }

    @Test
    void corruptLineKeepsFileForManualIntervention() throws Exception {
        // 损坏行=合规数据缺口：文件滞留（好行已投、ULID 幂等）触发 lag 告警人工介入，不静默丢弃
        Path file = coldFile("archive.2026-11-19.3.jsonl", """
                {"eventId":"01HWTEST0000000000000000000005","direction":"in","content":"好行"}
                {半行损坏
                """);
        when(esClient.bulk(any(BulkRequest.class))).thenAnswer(inv -> {
            BulkRequest request = inv.getArgument(0);
            return bulkOk(request.operations().size());
        });
        shipper.ship();
        assertTrue(Files.exists(file), "存在损坏行：文件滞留人工介入");
        verify(esClient).bulk(any(BulkRequest.class));
    }

    @Test
    void activeFileShipsIncrementallyWithoutDelete() throws Exception {
        // 活跃文件：内存偏移增量投（不删文件）；偏移确认推进后第二轮无重复投
        Path active = dir.resolve("archive.jsonl");
        Files.writeString(active, "{\"eventId\":\"01HWTEST0000000000000000000006\"}\n");
        when(esClient.bulk(any(BulkRequest.class))).thenAnswer(inv -> {
            BulkRequest request = inv.getArgument(0);
            return bulkOk(request.operations().size());
        });
        shipper.ship();
        assertTrue(Files.exists(active), "活跃文件增量投但不删");
        verify(esClient, org.mockito.Mockito.times(1)).bulk(any(BulkRequest.class));
        shipper.ship();   // 偏移已推进、无新行
        verify(esClient, org.mockito.Mockito.times(1)).bulk(any(BulkRequest.class));
    }

    @Test
    void activeFileRetryReshipsFromSameOffsetUntilConfirmed() throws Exception {
        // ES 失败：偏移不推进；恢复后同段重投（ULID 幂等）
        Path active = dir.resolve("archive.jsonl");
        Files.writeString(active, "{\"eventId\":\"01HWTEST0000000000000000000007\"}\n");
        when(esClient.bulk(any(BulkRequest.class)))
                .thenThrow(new java.io.IOException("es down"))
                .thenAnswer(inv -> bulkOk(((BulkRequest) inv.getArgument(0)).operations().size()));
        shipper.ship();   // 失败：偏移未推进
        shipper.ship();   // 恢复：同段重投
        assertTrue(Files.exists(active));
        verify(esClient, org.mockito.Mockito.times(2)).bulk(any(BulkRequest.class));
    }

    @Test
    void rolloverResetsStaleOffsetAndShipsNewActiveFileImmediately() throws Exception {
        // logback 轮转：活跃文件改名封存 + 新 archive.jsonl 从 0 起。偏移按路径记账仍停在旧文件大小——
        // 须复位到 0 全量重投（ULID 幂等），不得等新文件长过旧偏移（否则当天归档最长滞后一个轮转周期、
        // 跨偏移点的行被按损坏跳过）
        Path active = dir.resolve("archive.jsonl");
        Files.writeString(active,
                "{\"eventId\":\"01HWTEST000000000000000000000A\",\"direction\":\"in\",\"content\":\"旧-"
                        + "x".repeat(200) + "\"}\n");
        when(esClient.bulk(any(BulkRequest.class))).thenAnswer(inv -> {
            BulkRequest request = inv.getArgument(0);
            return bulkOk(request.operations().size());
        });
        shipper.ship();   // 偏移推进到旧文件行尾

        Path sealed = dir.resolve("archive.2026-11-25.0.jsonl");
        Files.move(active, sealed);
        Files.setLastModifiedTime(sealed, java.nio.file.attribute.FileTime.from(
                Instant.now().minus(2, ChronoUnit.MINUTES)));
        Files.writeString(active,
                "{\"eventId\":\"01HWTEST000000000000000000000B\",\"direction\":\"in\",\"content\":\"新\"}\n");
        shipper.ship();   // 封存全量投 + 新活跃文件复位后即投

        org.mockito.ArgumentCaptor<BulkRequest> captor = org.mockito.ArgumentCaptor.forClass(BulkRequest.class);
        verify(esClient, org.mockito.Mockito.times(3)).bulk(captor.capture());
        List<String> ids = captor.getAllValues().stream()
                .flatMap(r -> r.operations().stream()).map(op -> op.index().id()).toList();
        assertTrue(ids.contains("01HWTEST000000000000000000000B"),
                "轮转后新活跃文件的行立即投递（复位生效）: " + ids);
        assertFalse(Files.exists(sealed), "封存文件全量投完即删");

        shipper.ship();   // 无新数据：不再投（偏移已正确落在新的文件坐标上）
        verify(esClient, org.mockito.Mockito.times(3)).bulk(any(BulkRequest.class));
    }

    @Test
    void ensureCreatesIndexWithTemplateSettingsAndMappings() throws Exception {
        // 低优遗留项②：代码自建索引显式带模板同款 settings/mappings——replicas=0、ILM 两键、
        // 13 个 keyword 维度、ts/capturedAt epoch_millis、payload 不索引、content 按 IK 分支
        when(indicesClient.exists(any(
                co.elastic.clients.elasticsearch.indices.ExistsRequest.class)))
                .thenReturn(new co.elastic.clients.transport.endpoints.BooleanResponse(false));
        when(indicesClient.analyze(any(AnalyzeRequest.class))).thenReturn(null);   // 探测可达=有 IK
        shipper.ship();   // 空目录也先走 ensure

        org.mockito.ArgumentCaptor<CreateIndexRequest> captor =
                org.mockito.ArgumentCaptor.forClass(CreateIndexRequest.class);
        verify(indicesClient).create(captor.capture());
        CreateIndexRequest request = captor.getValue();
        assertTrue(request.index().startsWith("conversation-"), request.index());
        assertEquals("0", request.settings().numberOfReplicas(), "单节点 replicas=0（模板同款）");
        assertEquals("relay-archive-3y", request.settings().lifecycle().name(), "ILM 3 年保留");
        assertEquals("conversation-write", request.settings().lifecycle().rolloverAlias(), "ILM 滚动别名");
        var props = request.mappings().properties();
        assertEquals(17, props.size(), "模板全量字段（13 维度+content+ts+capturedAt+payload）");
        assertNotNull(props.get("eventId").keyword(), "eventId 须 keyword（动态映射成 text 会致排序/term 查空）");
        assertNotNull(props.get("userId").keyword());
        assertEquals("epoch_millis", props.get("ts").date().format());
        assertEquals("epoch_millis", props.get("capturedAt").date().format());
        assertEquals("ik_max_word", props.get("content").text().analyzer(), "IK 在场走 ik");
        assertEquals("ik_smart", props.get("content").text().searchAnalyzer());
        assertNotNull(props.get("content").text().fields().get("keyword").keyword());
        assertEquals(Boolean.FALSE, props.get("payload").object().enabled());
    }

    @Test
    void ensureWithoutIkFallsBackToStandardAnalyzer() throws Exception {
        // IK 探测失败（vanilla ES）：content 退化 standard——建索引带 ik 分析器会直接失败、中止整轮搬运
        when(indicesClient.exists(any(
                co.elastic.clients.elasticsearch.indices.ExistsRequest.class)))
                .thenReturn(new co.elastic.clients.transport.endpoints.BooleanResponse(false));
        when(indicesClient.analyze(any(AnalyzeRequest.class)))
                .thenThrow(new java.io.IOException("failed to find global analyzer [ik_max_word]"));
        shipper.ship();

        org.mockito.ArgumentCaptor<CreateIndexRequest> captor =
                org.mockito.ArgumentCaptor.forClass(CreateIndexRequest.class);
        verify(indicesClient).create(captor.capture());
        assertEquals("standard", captor.getValue().mappings().properties().get("content")
                .text().analyzer());
        assertEquals("standard", captor.getValue().mappings().properties().get("content")
                .text().searchAnalyzer());
    }

    @Test
    void monthFlipRechecksAliasAndDemotesOldWriteIndex() throws Exception {
        // 月切重检：月戳停在上月 → 跨月后 ensure 必须重跑。ES 实测禁止别名双写索引
        // （create/putAlias 整体 illegal_state_exception 拒绝），故先摘旧月写标志、再挂新月
        shipper.aliasReadyMonth = "conversation-2026.10";   // 直接置上月戳模拟跨月（包内可见）
        when(indicesClient.getAlias(any(co.elastic.clients.elasticsearch.indices.GetAliasRequest.class)))
                .thenReturn(co.elastic.clients.elasticsearch.indices.GetAliasResponse.of(g -> g.result(
                        java.util.Map.of("conversation-2026.10",
                                co.elastic.clients.elasticsearch.indices.get_alias.IndexAliases.of(a -> a.aliases(
                                        java.util.Map.of("conversation-write",
                                                co.elastic.clients.elasticsearch.indices.AliasDefinition.of(
                                                        al -> al.isWriteIndex(true)))))))));
        // setUp 默认 exists→true：当月索引已存在（置备脚本建）→ putAlias 补挂路径
        shipper.ship();

        org.mockito.ArgumentCaptor<co.elastic.clients.elasticsearch.indices.PutAliasRequest> captor =
                org.mockito.ArgumentCaptor.forClass(co.elastic.clients.elasticsearch.indices.PutAliasRequest.class);
        verify(indicesClient, org.mockito.Mockito.times(2)).putAlias(captor.capture());
        var calls = captor.getAllValues();
        assertEquals(List.of("conversation-2026.10"), calls.get(0).index());
        assertEquals(Boolean.FALSE, calls.get(0).isWriteIndex(), "旧月写标志先摘（否则新月挂标志被 ES 整体拒绝）");
        assertEquals("conversation-write", calls.get(0).name());
        assertEquals(List.of("conversation-" + java.time.LocalDate.now().format(ArchiveShipper.MONTH_FORMAT)),
                calls.get(1).index(), "写入切换到当月索引");
        assertEquals(Boolean.TRUE, calls.get(1).isWriteIndex());
    }

    @Test
    void sameMonthStampSkipsEnsureCalls() throws Exception {
        // 同月月戳命中：不再对 ES 发 exists/getAlias/putAlias——健康期每 5s 一轮零额外开销
        shipper.aliasReadyMonth = "conversation-" + java.time.LocalDate.now().format(ArchiveShipper.MONTH_FORMAT);
        Path active = dir.resolve("archive.jsonl");
        Files.writeString(active, "{\"eventId\":\"01HWTEST000000000000000000000C\"}\n");
        when(esClient.bulk(any(BulkRequest.class))).thenAnswer(inv ->
                bulkOk(((BulkRequest) inv.getArgument(0)).operations().size()));
        shipper.ship();
        verify(indicesClient, org.mockito.Mockito.never()).exists(any(
                co.elastic.clients.elasticsearch.indices.ExistsRequest.class));
        verify(indicesClient, org.mockito.Mockito.never()).putAlias(any(
                co.elastic.clients.elasticsearch.indices.PutAliasRequest.class));
        verify(indicesClient, org.mockito.Mockito.never()).getAlias(any(
                co.elastic.clients.elasticsearch.indices.GetAliasRequest.class));
    }

    /** 写冷文件（mtime 拨回 2 分钟前） */
    private Path coldFile(String name, String content) throws Exception {
        Path file = dir.resolve(name);
        Files.writeString(file, content);
        Files.setLastModifiedTime(file, java.nio.file.attribute.FileTime.from(
                Instant.now().minus(2, ChronoUnit.MINUTES)));
        return file;
    }

    private static BulkResponse bulkOk(int count) {
        return BulkResponse.of(r -> r.took(1).errors(false).items(
                java.util.stream.IntStream.range(0, count)
                        .mapToObj(i -> item("id-" + i, 201)).toList()));
    }

    private static BulkResponseItem item(String id, int status) {
        return BulkResponseItem.of(i -> i.id(id).status(status)
                .index("conversation-write")
                .operationType(co.elastic.clients.elasticsearch.core.bulk.OperationType.Index));
    }
}
