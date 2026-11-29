package com.relaygate.archive;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * 归档查询单测：通配索引+双键排序、size 封顶、游标解码挂 search_after、
 * ES 异常 → ARCHIVE_UNAVAILABLE（503）。
 */
@ExtendWith(MockitoExtension.class)
class ArchiveQueryServiceImplTest {

    @Mock
    private ElasticsearchClient esClient;

    private ArchiveQueryServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new ArchiveQueryServiceImpl(esClient);
    }

    @Test
    void queryHitsWildcardIndexWithStableSortAndSizeCap() throws Exception {
        when(esClient.search(any(SearchRequest.class), any(Class.class))).thenReturn(response(2, true));
        ArchiveQueryService.ArchivePage page = service.query(filter(500, null));
        assertEquals(1234, page.total(), "total=trackTotalHits 命中总数（非本页条数）");
        assertEquals(2, page.items().size());
        assertEquals(2, page.items().size());
        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        org.mockito.Mockito.verify(esClient).search(captor.capture(), any(Class.class));
        SearchRequest request = captor.getValue();
        assertEquals(List.of("conversation-*"), request.index(), "查 3 年全量（不只当月）");
        assertEquals(100, request.size(), "size 封顶 100");
        assertEquals(SortOrder.Desc, request.sort().get(0).field().order());
        assertEquals("ts", request.sort().get(0).field().field());
        assertEquals("eventId", request.sort().get(1).field().field(), "双键稳定序（同 ts 消歧）");
        assertNull(page.nextCursor(), "不足一页无游标");
    }

    @Test
    void cursorDrivesSearchAfterAndPaging() throws Exception {
        when(esClient.search(any(SearchRequest.class), any(Class.class))).thenAnswer(
                inv -> response(((SearchRequest) inv.getArgument(0)).size(), false));
        String cursor = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("1794987837406|01HWTEST00000000000000000009".getBytes());
        ArchiveQueryService.ArchivePage page = service.query(filter(20, cursor));
        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        org.mockito.Mockito.verify(esClient).search(captor.capture(), any(Class.class));
        List<FieldValue> after = captor.getValue().searchAfter();
        assertEquals(1794987837406L, after.get(0).longValue(), "游标 ts 恢复");
        assertEquals("01HWTEST00000000000000000009", after.get(1).stringValue(), "游标 eventId 恢复");
        assertNotNull(page.nextCursor(), "满页有下一页游标");
        // 坏游标按首页处理（不抛）
        service.query(filter(20, "!!!not-base64!!!"));
    }

    @Test
    void esFailureMapsToArchiveUnavailable() throws Exception {
        when(esClient.search(any(SearchRequest.class), any(Class.class)))
                .thenThrow(new java.io.IOException("es down"));
        RelayException e = assertThrows(RelayException.class,
                () -> service.query(filter(20, null)));
        assertEquals(ErrorCode.ARCHIVE_UNAVAILABLE, e.getErrorCode());
    }

    private ArchiveQueryService.ArchiveQueryFilter filter(int size, String cursor) {
        return new ArchiveQueryService.ArchiveQueryFilter("in", null, null, null,
                "企业微信", null, null, size, cursor);
    }

    private SearchResponse<Map> response(int hits, boolean fewerThanSize) {
        List<Hit<Map>> list = java.util.stream.IntStream.range(0, hits)
                .mapToObj(i -> Hit.<Map>of(h -> h
                        .index("conversation-2026.11")
                        .id("ev-" + i)
                        .source(Map.of("eventId", "ev-" + i, "content", "第" + i + "条"))
                        .sort(List.of(FieldValue.of(1794987837400L - i),
                                FieldValue.of("01HWTEST00000000000000000000" + i)))))
                .toList();
        return SearchResponse.of(s -> s.took(1).timedOut(false)
                .shards(sh -> sh.total(1).successful(1).skipped(0).failed(0))
                .hits(h -> h
                .total(t -> t.value(1234).relation(co.elastic.clients.elasticsearch.core.search.TotalHitsRelation.Eq))
                .hits(fewerThanSize ? list.subList(0, 2) : list)));
    }
}
