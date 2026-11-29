package com.relaygate.stream;

import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.RelayProperties;
import com.relaygate.wal.DegradedState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.charset.StandardCharsets;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * 流式会话管理：relay:ss:{messageId} HASH（content 累积 / finish / sentLen / lastTs），
 * TTL 1h；append 原子追加（Lua），拉取应答按 sentLen 返回增量；空闲超阈值自动 finish 防气泡悬挂。
 *
 * <p>降级行为：append 503（写不了会话状态，用户侧由拉取兜底应答 finish=true+繁忙文案）；
 * 拉取无会话 → 应答 finish=true（占位不需要 Redis，气泡不会悬挂）。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StreamSessionManager {

    /** append Lua：会话不存在返回 {-1,'0',''}（占位时初始化过，缺失=真过期/降级）；存在则原子追加+finish+TTL 刷新。
     *  返回 [len, prevFinish, content]——prevFinish 供归档判定「首置 finish」，
     *  content 为拼接后完整内容（归档取全文，严禁逐 delta） */
    static final String APPEND_LUA = """
            local key = KEYS[1]
            if redis.call('EXISTS', key) == 0 then
                return {-1, '0', ''}
            end
            local add = ARGV[1]
            local finish = ARGV[2]
            local ttl = tonumber(ARGV[3])
            local nowMs = ARGV[4]
            local prevFinish = redis.call('HGET', key, 'finish') or '0'
            local content = redis.call('HGET', key, 'content')
            if not content then content = '' end
            content = content .. add
            redis.call('HSET', key, 'content', content, 'finish', finish, 'lastTs', nowMs)
            redis.call('EXPIRE', key, ttl)
            return {#content, prevFinish, content}
            """;

    /** create Lua：占位时初始化会话（content 空/finish=0/lastTs/createdAt），已存在不覆盖（幂等）。
     *  createdAt=会话出生时刻：10min 强制收尾按出生时刻计时——认领重建不重置窗口 */
    static final String CREATE_LUA = """
            local key = KEYS[1]
            if redis.call('EXISTS', key) == 0 then
                redis.call('HSET', key, 'content', '', 'finish', '0', 'lastTs', ARGV[1], 'createdAt', ARGV[1])
                redis.call('EXPIRE', key, tonumber(ARGV[2]))
                return 1
            end
            return 0
            """;

    /** pull Lua：返回增量（sentLen 后的内容）并推进 sentLen；会话不存在返回 exists=0 */
    static final String PULL_LUA = """
            local key = KEYS[1]
            local content = redis.call('HGET', key, 'content')
            if not content then
                return {0, '', 1}
            end
            local sentLen = tonumber(redis.call('HGET', key, 'sentLen') or '0')
            if sentLen == nil then sentLen = 0 end
            local delta = string.sub(content, sentLen + 1)
            redis.call('HSET', key, 'sentLen', #content)
            local finish = tonumber(redis.call('HGET', key, 'finish') or '0')
            return {1, delta, finish}
            """;

    /** peek Lua：只读返回全量内容/sentLen/finish/createdAt，不推进——
     *  推送成功后才 advance，推送失败下轮重推同段（内容不丢）；createdAt 缺省 0（v2.9 前存量会话） */
    static final String PEEK_LUA = """
            local key = KEYS[1]
            local content = redis.call('HGET', key, 'content')
            if not content then
                return {0, '', 0, 1, 0}
            end
            local sentLen = tonumber(redis.call('HGET', key, 'sentLen') or '0') or 0
            local finish = tonumber(redis.call('HGET', key, 'finish') or '0')
            local createdAt = tonumber(redis.call('HGET', key, 'createdAt') or '0') or 0
            return {1, content, sentLen, finish, createdAt}
            """;

    /** close-by-send Lua：会话不存在返回 0（已过期/降级期未建——无事可收）；
     *  存在则一次性置 content/sentLen/finish=1/finalAck=1/lastTs（原子；HSET 不动 TTL）——终帧已由 send 直发
     *  并经平台 ack，空闲扫描（finish=1 跳过）与接管认领（finish=1∧finalAck=1 跳过）均不再过问 */
    static final String CLOSE_BY_SEND_LUA = """
            local key = KEYS[1]
            if redis.call('EXISTS', key) == 0 then
                return 0
            end
            redis.call('HSET', key, 'content', ARGV[1], 'sentLen', ARGV[2], 'finish', '1', 'finalAck', '1', 'lastTs', ARGV[3])
            return 1
            """;

    /** 会话 hash 字段：内容（累积） */
    private static final String FIELD_CONTENT = "content";

    /** 会话 hash 字段：是否收尾 */
    private static final String FIELD_FINISH = "finish";

    /** 会话 hash 字段：最后活动时间（毫秒） */
    private static final String FIELD_LAST_TS = "lastTs";

    /** 会话 hash 字段：会话出生时刻（毫秒，v2.9——10min 强制收尾计时基准） */
    private static final String FIELD_CREATED_AT = "createdAt";

    /** 会话 hash 字段：终帧收口证实标记 */
    private static final String FIELD_FINAL_ACK = "finalAck";

    /** 空闲扫描每页键数上限 */
    private static final int SCAN_COUNT = 200;

    /** 配置 */
    private final RelayProperties relayProperties;

    /** Redis 操作模板 */
    private final StringRedisTemplate redisTemplate;

    /** 降级状态机 */
    private final DegradedState degradedState;

    /** 内容归档记录器 */
    private final com.relaygate.archive.ArchiveRecorder archiveRecorder;

    /** 投递ID索引（归档元数据补齐） */
    private final com.relaygate.queue.MessageIdIndex messageIdIndex;

    /** bot 配置注册中心（归档 bot 元数据） */
    private final com.relaygate.config.BotConfigRegistry botConfigRegistry;

    /** append 脚本（v2.7 起返回 [len, prevFinish, content] 列表） */
    private final DefaultRedisScript<List> appendScript = new DefaultRedisScript<>(APPEND_LUA, List.class);

    /** create 脚本 */
    private final DefaultRedisScript<Long> createScript = new DefaultRedisScript<>(CREATE_LUA, Long.class);

    /** pull 脚本 */
    private final DefaultRedisScript<List> pullScript = new DefaultRedisScript<>(PULL_LUA, List.class);

    /** peek 脚本（长连接推送） */
    private final DefaultRedisScript<List> peekScript = new DefaultRedisScript<>(PEEK_LUA, List.class);

    /** close-by-send 脚本 */
    private final DefaultRedisScript<Long> closeBySendScript = new DefaultRedisScript<>(CLOSE_BY_SEND_LUA, Long.class);

    /**
     * 初始化流式会话（智能机器人回占位时调用；幂等：已存在不覆盖）。
     * 必须在占位前建会话——否则 agent 首次 append 前企微拉取发现无会话，
     * 会按「降级/过期」口径回 busy+finish=true，正常处理期气泡被提前关闭。
     * best-effort：失败仅记日志，拉取侧 busy 兜底。
     *
     * @param messageId 投递ID（会话键）
     */
    public void create(String messageId) {
        try {
            redisTemplate.execute(createScript, List.of(RedisKeys.streamSession(messageId)),
                    String.valueOf(System.currentTimeMillis()),
                    String.valueOf(Duration.ofHours(relayProperties.getStream().getSessionTtlHours()).toSeconds()));
        } catch (Exception e) {
            log.warn("流式会话初始化失败（拉取侧 busy 兜底）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /**
     * 追加流式内容（agent 调 append API 的落地实现）。
     *
     * @param messageId 投递ID（会话键）
     * @param content   本次增量内容
     * @param finish    是否收尾
     * @throws RelayException DEGRADED：Redis 降级期；SESSION_NOT_FOUND：会话未初始化或 TTL 已过
     */
    public void append(String messageId, String content, boolean finish) {
        if (!degradedState.isRedisHealthy()) {
            throw new RelayException(ErrorCode.DEGRADED, "Redis 降级期 append 不可用（用户侧由拉取兜底应答）");
        }
        String key = RedisKeys.streamSession(messageId);
        try {
            List result = redisTemplate.execute(appendScript, List.of(key),
                    content == null ? "" : content,
                    finish ? "1" : "0",
                    String.valueOf(Duration.ofHours(relayProperties.getStream().getSessionTtlHours()).toSeconds()),
                    String.valueOf(System.currentTimeMillis()));
            if (result == null || result.size() < 3 || toLong(result.get(0)) < 0) {
                throw new RelayException(ErrorCode.SESSION_NOT_FOUND, "messageId=" + messageId);
            }
            // 内容归档·出·流式正常收尾：首置 finish 才归档（重复 finish 幂等跳过），
            // 拼接后完整内容（严禁逐 delta）
            if (finish && !"1".equals(String.valueOf(result.get(1)))) {
                archiveFinish(messageId, String.valueOf(result.get(2)), "finish");
            }
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            degradedState.markRedisDown("append 异常: " + e.getMessage());
            throw new RelayException(ErrorCode.DEGRADED, "append 会话写入失败", e);
        }
    }

    /**
     * 只读探测：返回全量内容/sentLen/finish，不推进。
     * 推送成功后由 {@link #advance} 推进；异常按「会话不存在」口径返回（推送侧下轮重试）。
     *
     * @param messageId 流式占位 id
     * @return 探测结果（exists=false 表示会话已过期/异常）
     */
    public PeekResult peek(String messageId) {
        try {
            List result = redisTemplate.execute(peekScript, List.of(RedisKeys.streamSession(messageId)));
            if (result == null || result.size() < 4) {
                return PeekResult.expired();
            }
            long exists = toLong(result.get(0));
            if (exists == 0) {
                return PeekResult.expired();
            }
            // createdAt（第 5 元）为 v2.9 增量：存量会话/旧脚本返回 4 元时按 0（认领侧退化用注册时刻）
            long createdAt = result.size() >= 5 ? toLong(result.get(4)) : 0;
            return new PeekResult(true, String.valueOf(result.get(1)),
                    toLong(result.get(2)), toLong(result.get(3)) == 1, createdAt);
        } catch (Exception e) {
            log.debug("peek 会话异常 messageId={}: {}", messageId, e.getMessage());
            return PeekResult.expired();
        }
    }

    /**
     * 写终帧收口证实标记：终帧 ack 成功写 1、连败出清单写 orphan 墓碑
     * （防后续切换重复认领）。best-effort：失败仅日志（最坏=下次切换重认领一次、护栏自限）。
     */
    public void markFinalAck(String messageId, String value) {
        try {
            redisTemplate.opsForHash().put(RedisKeys.streamSession(messageId), FIELD_FINAL_ACK, value);
        } catch (Exception e) {
            log.warn("finalAck 标记写入失败（best-effort）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /**
     * send 定稿后的会话收口：
     * 会话一次性置「内容=send 全文 / 已全推 / finish=1 / finalAck=1」，与群内气泡终态一致——其后空闲扫描
     * 与接管认领均跳过（防对已定稿气泡补发空内容终帧、多记空内容收尾归档）。<b>不归档</b>（send 自身记 REPLY_SEND，
     * 防同一回答双留痕）；会话已过期/未建则无事可收。best-effort：失败仅日志（最坏=其后空闲收尾
     * 多补一帧空终帧，与 StreamPusher 存量路径同形）。
     *
     * @param messageId 投递ID（会话键 = 气泡流 id）
     * @param content   send 全文（与气泡终态一致）
     */
    public void closeBySend(String messageId, String content) {
        String full = content == null ? "" : content;
        try {
            redisTemplate.execute(closeBySendScript, List.of(RedisKeys.streamSession(messageId)),
                    full,
                    String.valueOf(full.getBytes(StandardCharsets.UTF_8).length),
                    String.valueOf(System.currentTimeMillis()));
        } catch (Exception e) {
            log.warn("send 收口置位失败（best-effort）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /**
     * 扫描「未证实收口」会话：finish=0，或 finish=1 且
     * finalAck≠1/orphan（终帧结局未知——旧主恰在 finish append 与终帧 ack 之间失主的静默悬挂盲区）。
     *
     * <p>SCAN 为全键空间遍历（MATCH 服务端过滤仍走全槽），COUNT 5000；逐键读管线化——
     * 键分批（500）multiGet（finish/finalAck/createdAt 一次读完，先过滤后索引读）。
     * 切主低频（发布+故障）可接受；键量成瓶颈的演进位=会话索引 ZSET。</p>
     *
     * @param consumer 候选会话回调（messageId、createdAt 毫秒；createdAt 缺省 0）
     */
    public void scanUnclosedSessions(java.util.function.BiConsumer<String, Long> consumer) {
        try (Cursor<String> cursor = redisTemplate.scan(ScanOptions.scanOptions()
                .match(RedisKeys.streamSession("*")).count(5000).build())) {
            List<String> batch = new java.util.ArrayList<>(500);
            while (cursor.hasNext()) {
                batch.add(messageIdOf(cursor.next()));
                if (batch.size() >= 500) {
                    drainBatch(batch, consumer);
                }
            }
            drainBatch(batch, consumer);
        } catch (Exception e) {
            log.warn("未收口会话扫描异常（本轮放弃，下次切主重扫）: {}", e.getMessage());
        }
    }

    /** 批量读会话 hash 过滤未证实收口 */
    @SuppressWarnings("unchecked")
    private void drainBatch(List<String> batch, java.util.function.BiConsumer<String, Long> consumer) {
        if (batch.isEmpty()) {
            return;
        }
        List<String> keys = batch.stream().map(RedisKeys::streamSession).toList();
        List<Object> rows;
        try {
            rows = (List<Object>) redisTemplate.executePipelined((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                var hash = conn.hashCommands();
                byte[] fFinish = FIELD_FINISH.getBytes(StandardCharsets.UTF_8);
                byte[] fAck = FIELD_FINAL_ACK.getBytes(StandardCharsets.UTF_8);
                byte[] fBorn = FIELD_CREATED_AT.getBytes(StandardCharsets.UTF_8);
                for (String key : keys) {
                    byte[] kb = key.getBytes(StandardCharsets.UTF_8);
                    hash.hGet(kb, fFinish);
                    hash.hGet(kb, fAck);
                    hash.hGet(kb, fBorn);
                }
                return null;
            });
        } catch (Exception e) {
            log.warn("认领批量读失败（本批跳过）: {}", e.getMessage());
            batch.clear();
            return;
        }
        for (int i = 0; i < batch.size(); i++) {
            String finish = pipelinedString(rows, i * 3);
            String finalAck = pipelinedString(rows, i * 3 + 1);
            String born = pipelinedString(rows, i * 3 + 2);
            boolean finished = "1".equals(finish);
            boolean confirmed = "1".equals(finalAck) || "orphan".equals(finalAck);
            if (finished && confirmed) {
                continue;   // 已证实收口/orphan 墓碑：跳过
            }
            long createdAt;
            try {
                createdAt = Long.parseLong(born == null ? "0" : born);
            } catch (NumberFormatException e) {
                createdAt = 0;
            }
            consumer.accept(batch.get(i), createdAt);
        }
        batch.clear();
    }

    /** pipelined 结果项 → 字符串（null 安全；防御 byte[] 未反序列化形态） */
    private static String pipelinedString(List<Object> rows, int index) {
        if (rows == null || index >= rows.size() || rows.get(index) == null) {
            return null;
        }
        Object v = rows.get(index);
        return v instanceof byte[] b ? new String(b, StandardCharsets.UTF_8) : String.valueOf(v);
    }

    /** relay:ss:{messageId} → messageId */
    private static String messageIdOf(String key) {
        int idx = key.lastIndexOf("ss:");
        return idx >= 0 ? key.substring(idx + 3) : key;
    }

    /**
     * 推进推送位点（长连接推送 ack 成功后调用；best-effort）。sentLen 语义＝
     * **已推全量长度**——推送侧仅用于判断缓冲有无新内容，不再切增量；失败则下轮按旧位点
     * 判定有新内容、重推全量（替换语义下幂等，无重复显示）。
     *
     * @param messageId 流式占位 id
     * @param sentBytes 已推送字节数（UTF-8 口径，与 Lua #content 一致）
     */
    public void advance(String messageId, long sentBytes) {
        try {
            redisTemplate.opsForHash().put(RedisKeys.streamSession(messageId), "sentLen",
                    String.valueOf(sentBytes));
        } catch (Exception e) {
            log.warn("advance 失败（下轮按旧 sentLen 重推全量，替换语义幂等）messageId={}: {}",
                    messageId, e.getMessage());
        }
    }

    /**
     * 拉取应答（企微流式刷新事件到达时取增量）。
     *
     * <p><b>替换语义相容性待审</b>：平台 stream 已二次
     * 定谳为每拍全量替换，本方法按 sentLen 返**增量**的口径与替换语义的相容性
     * 需结合 webhook pull 路径调用方单独核实——本次改造不动 pull 链路，仅标注存疑。</p>
     *
     * @param messageId 流式占位 id
     * @return 增量与 finish 状态（会话不存在按 finish=true 口径返回，气泡不悬挂）
     */
    public PullResult pull(String messageId) {
        String key = RedisKeys.streamSession(messageId);
        try {
            List result = redisTemplate.execute(pullScript, List.of(key));
            if (result == null || result.size() < 3) {
                return PullResult.finishedEmpty();
            }
            long exists = toLong(result.get(0));
            String delta = String.valueOf(result.get(1));
            long finish = toLong(result.get(2));
            if (exists == 0) {
                // 无会话：降级期/已过期 → finish=true
                return PullResult.finishedEmpty();
            }
            return new PullResult(true, delta, finish == 1);
        } catch (Exception e) {
            log.warn("拉取会话异常 messageId={}: {}", messageId, e.getMessage());
            return PullResult.finishedEmpty();
        }
    }

    /** 空闲自动 finish：每 30s 扫描，超阈值未活动的未收尾会话强制 finish（防气泡悬挂）；
     *  置位处归档完整内容 */
    @Scheduled(fixedDelay = 30000, scheduler = com.relaygate.config.SchedulingDomains.LONGCONN)
    public void autoFinishIdleSessions() {
        com.relaygate.config.ScheduledTaskPulse.mark(com.relaygate.config.ScheduledTaskPulse.STREAM_IDLESCAN);
        if (!degradedState.isRedisHealthy()) {
            return;
        }
        long idleMillis = Duration.ofSeconds(relayProperties.getStream().getIdleFinishSeconds()).toMillis();
        long now = System.currentTimeMillis();
        try (Cursor<String> cursor = redisTemplate.scan(ScanOptions.scanOptions()
                .match(RedisKeys.streamSession("*")).count(SCAN_COUNT).build())) {
            int finished = 0;
            while (cursor.hasNext()) {
                String key = cursor.next();
                List<Object> raw = redisTemplate.opsForHash().multiGet(key,
                        List.of(FIELD_FINISH, FIELD_LAST_TS, FIELD_CONTENT));
                // 字段缺失（String.valueOf(null)=="null" 恒非 null，须先判原值）或非数字：跳过本键不中止整轮
                if (raw == null || raw.size() < 3 || raw.get(0) == null || raw.get(1) == null) {
                    continue;
                }
                if ("1".equals(String.valueOf(raw.get(0)))) {
                    continue;
                }
                long lastTs;
                try {
                    lastTs = Long.parseLong(String.valueOf(raw.get(1)));
                } catch (NumberFormatException e) {
                    continue;
                }
                if (now - lastTs >= idleMillis) {
                    redisTemplate.opsForHash().put(key, FIELD_FINISH, "1");
                    finished++;
                    archiveFinish(messageIdOf(key), raw.get(2) == null ? "" : String.valueOf(raw.get(2)),
                            "idle_finish");
                }
            }
            if (finished > 0) {
                log.info("空闲会话自动 finish {} 个（阈值 {}s）", finished,
                        relayProperties.getStream().getIdleFinishSeconds());
            }
        } catch (Exception e) {
            log.debug("空闲会话扫描异常（下轮重试）: {}", e.getMessage());
        }
    }

    /**
     * 流式收尾归档：元数据经 msgid 索引 best-effort 补齐
     * （索引 TTL 过/写失败则相应字段留空——归档事件仍落不全弃；msgId 索引未存、恒空）；
     * 恒 best-effort 不抛。
     */
    private void archiveFinish(String messageId, String fullContent, String outcome) {
        try {
            String botKey = "";
            String chatId = "";
            String userId = "";
            var info = messageIdIndex.loadBatch(List.of(messageId)).get(messageId);
            if (info != null) {
                botKey = info.botKey();
                chatId = info.chatId();
                userId = info.userId();
            } else {
                log.debug("流式收尾归档无索引（字段留空）messageId={}", messageId);
            }
            var bot = botConfigRegistry.getBot(botKey)
                    .orElse(UNKNOWN_BOT);   // 索引缺失/bot 已下线：字段不全仍归档（合规留痕优先）
            archiveRecorder.recordStreamFinish(bot, messageId, "", chatId, userId, fullContent, outcome);
        } catch (Exception e) {
            log.debug("流式收尾归档异常（best-effort）messageId={}: {}", messageId, e.getMessage());
        }
    }

    /** 索引缺失时的占位 bot 配置（botKey 留空对账；corpId/type 同空） */
    private static final com.relaygate.config.BotRuntimeConfig UNKNOWN_BOT =
            new com.relaygate.config.BotRuntimeConfig("", com.relaygate.config.BotType.SMART, "", null,
                    null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, "", "",
                    "", "", java.util.Set.of(), false, null, java.util.Map.of(), java.util.Map.of(), false);

    private static long toLong(Object v) {
        try {
            return Long.parseLong(String.valueOf(v));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * 拉取结果。
     *
     * @param exists 会话是否存在
     * @param delta  本次增量内容
     * @param finish 是否已收尾
     */
    public record PullResult(boolean exists, String delta, boolean finish) {

        /** 无会话/异常兜底：按已收尾空增量应答 */
        static PullResult finishedEmpty() {
            return new PullResult(false, "", true);
        }
    }

    /**
     * 只读探测结果。
     *
     * @param exists   会话是否存在
     * @param content  全量累积内容（UTF-8）
     * @param sentLen  已推送字节数
     * @param finish   是否已收尾
     * @param bornAt   会话出生时刻毫秒（0=v2.9 前存量会话，调用侧退化用注册时刻）
     */
    public record PeekResult(boolean exists, String content, long sentLen, boolean finish, long bornAt) {

        /** 过期/异常兜底 */
        public static PeekResult expired() {
            return new PeekResult(false, "", 0, true, 0);
        }
    }
}
