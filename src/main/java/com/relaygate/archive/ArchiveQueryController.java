package com.relaygate.archive;

import com.relaygate.admin.AdminGuard;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 归档查询端点。
 */
@RestController
@RequestMapping("/admin/archive")
@RequiredArgsConstructor
public class ArchiveQueryController {

    private final AdminGuard adminGuard;

    private final ArchiveQueryService archiveQueryService;

    /**
     * 分页查询归档事件。
     *
     * @param direction in / out（可选）
     * @param keyword   content 全文检索（ik_smart）
     * @param from/to   时间窗（epoch 毫秒，可选）
     * @param size      单页 ≤100（默认 20）
     * @param cursor    上一页返回的 nextCursor
     * @return {total, items, nextCursor}
     */
    @GetMapping
    public Map<String, Object> query(
            @RequestHeader(value = AdminGuard.ADMIN_HEADER, required = false) String token,
            @RequestParam(required = false) String direction,
            @RequestParam(required = false) String botKey,
            @RequestParam(required = false) String chatId,
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) Long from,
            @RequestParam(required = false) Long to,
            @RequestParam(required = false, defaultValue = "20") int size,
            @RequestParam(required = false) String cursor) {
        adminGuard.requireAdmin(token);
        ArchiveQueryService.ArchivePage page = archiveQueryService.query(
                new ArchiveQueryService.ArchiveQueryFilter(direction, botKey, chatId, userId,
                        keyword, from, to, size, cursor));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("total", page.total());
        body.put("items", page.items());
        body.put("nextCursor", page.nextCursor());
        return body;
    }
}
