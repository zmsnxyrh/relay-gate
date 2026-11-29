package com.relaygate.archive;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * 归档查询实现：ES conversation-*（3 年全量，不只当月）——keyword 走 content 全文（ik_smart，
 * mapping 决定）；分页 search_after 游标（ts desc + eventId desc 双键稳定序）；size ≤100。
 *
 * <p>ES 不可用抛 {@link ErrorCode#ARCHIVE_UNAVAILABLE}（HTTP 503）——归档查询口不在消息主链。</p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ArchiveQueryServiceImpl implements ArchiveQueryService {

    /** 单页上限 */
    static final int MAX_SIZE = 100;

    private final ElasticsearchClient esClient;

    @Override
    public ArchivePage query(ArchiveQueryFilter filter) {
        int size = Math.max(1, Math.min(filter.size() <= 0 ? 20 : filter.size(), MAX_SIZE));
        try {
            // 显式 SearchRequest（Function 重载为 final，mock/拦截不可覆写——与 Shipper 同口径）
            co.elastic.clients.elasticsearch.core.SearchRequest request =
                    co.elastic.clients.elasticsearch.core.SearchRequest.of(s -> {
                        s.index("conversation-*")
                                .ignoreUnavailable(true)
                                .size(size)
                                .trackTotalHits(t -> t.enabled(true))
                                .sort(so -> so.field(f -> f.field("ts").order(SortOrder.Desc)))
                                .sort(so -> so.field(f -> f.field("eventId").order(SortOrder.Desc)));
                        applyCursor(s, filter.cursor());
                        s.query(buildQuery(filter));
                        return s;
                    });
            SearchResponse<Map> response = esClient.search(request, Map.class);
            List<Map<String, Object>> items = new ArrayList<>();
            String lastTs = null;
            String lastEventId = null;
            for (Hit<Map> hit : response.hits().hits()) {
                if (hit.source() != null) {
                    items.add(hit.source());
                }
                if (hit.sort() != null && hit.sort().size() >= 2) {
                    lastTs = String.valueOf(hit.sort().get(0));
                    lastEventId = String.valueOf(hit.sort().get(1));
                }
            }
            long total = response.hits().total() == null ? items.size() : response.hits().total().value();
            String nextCursor = items.size() == size && lastTs != null
                    ? encodeCursor(lastTs, lastEventId) : null;
            return new ArchivePage(total, items, nextCursor);
        } catch (IOException e) {
            throw new RelayException(ErrorCode.ARCHIVE_UNAVAILABLE, "ES 查询失败: " + e.getMessage(), e);
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            throw new RelayException(ErrorCode.ARCHIVE_UNAVAILABLE, "ES 查询异常: " + e.getMessage(), e);
        }
    }

    /** 组装 bool 查询：keyword 全文 + 维度精确 + 时间窗（全部可空） */
    private Query buildQuery(ArchiveQueryFilter f) {
        return Query.of(q -> q.bool(b -> {
            if (notBlank(f.keyword())) {
                b.must(m -> m.match(mm -> mm.field("content").query(f.keyword())));
            }
            if (notBlank(f.direction())) {
                b.filter(fi -> fi.term(t -> t.field("direction").value(f.direction())));
            }
            if (notBlank(f.botKey())) {
                b.filter(fi -> fi.term(t -> t.field("botKey").value(f.botKey())));
            }
            if (notBlank(f.chatId())) {
                b.filter(fi -> fi.term(t -> t.field("chatId").value(f.chatId())));
            }
            if (notBlank(f.userId())) {
                b.filter(fi -> fi.term(t -> t.field("userId").value(f.userId())));
            }
            if (f.fromMillis() != null || f.toMillis() != null) {
                b.filter(fi -> fi.range(r -> {
                    r.number(n -> {
                        n.field("ts");
                        if (f.fromMillis() != null) {
                            n.gte((double) f.fromMillis());
                        }
                        if (f.toMillis() != null) {
                            n.lte((double) f.toMillis());
                        }
                        return n;
                    });
                    return r;
                }));
            }
            return b;
        }));
    }

    /** 游标解码并挂 search_after（ts|eventId 双键 Base64；损坏游标按无游标处理） */
    private void applyCursor(co.elastic.clients.elasticsearch.core.SearchRequest.Builder s, String cursor) {
        if (!notBlank(cursor)) {
            return;
        }
        try {
            String decoded = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
            int split = decoded.indexOf('|');
            long ts = Long.parseLong(decoded.substring(0, split));
            String eventId = decoded.substring(split + 1);
            s.searchAfter(List.of(co.elastic.clients.elasticsearch._types.FieldValue.of(ts),
                    co.elastic.clients.elasticsearch._types.FieldValue.of(eventId)));
        } catch (Exception e) {
            log.debug("归档查询游标损坏（按首页处理）: {}", cursor);
        }
    }

    private String encodeCursor(String ts, String eventId) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((ts + "|" + eventId).getBytes(StandardCharsets.UTF_8));
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
