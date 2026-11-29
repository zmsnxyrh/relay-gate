package com.relaygate.sender;

import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * webhook 出站限速：20 条/分钟/bot（企微硬限）。
 * 进程内滑动窗口——webhook 通道不依赖 Redis，降级期可继续服务。
 */
@Component
public class WebhookRateLimiter {

    /** 窗口时长（毫秒） */
    private static final long WINDOW_MILLIS = 60_000L;

    /** 窗口内上限 */
    private static final int LIMIT = 20;

    /** per-bot 时间戳窗口 */
    private final Map<String, Deque<Long>> windows = new ConcurrentHashMap<>();

    /**
     * 尝试获取一个发送名额。
     *
     * @param botKey 机器人标识
     * @return true = 允许发送；false = 超限（调用方透传 45009 语义）
     */
    public boolean tryAcquire(String botKey) {
        long now = System.currentTimeMillis();
        Deque<Long> window = windows.computeIfAbsent(botKey, k -> new ArrayDeque<>());
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() >= WINDOW_MILLIS) {
                window.pollFirst();
            }
            if (window.size() >= LIMIT) {
                return false;
            }
            window.addLast(now);
            return true;
        }
    }
}
