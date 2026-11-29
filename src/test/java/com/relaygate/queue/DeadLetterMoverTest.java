package com.relaygate.queue;

import com.relaygate.audit.AuditLogger;
import com.relaygate.common.InstanceIdentity;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotConfigRegistry;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.db.DeadLetterStore;
import com.relaygate.db.entity.DeadLetterEntity;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 死信 PEL 回收回归（2026-11-17 审查发现）：
 * XREADGROUP ">" 不重投 pending 条目——归档中断（PG 挂/崩溃）的死信若无 XCLAIM 回收，
 * 会永久滞留 PEL 成为「不在 PG 表=不可查不可重放」的幽灵消息。
 */
class DeadLetterMoverTest {

    private static final String DEAD_KEY = "relay:stream:demo:dead";

    private StringRedisTemplate redisTemplate;
    private StreamOperations<String, Object, Object> streamOps;
    private DeadLetterStore store;
    private SimpleMeterRegistry meterRegistry;
    private DeadLetterMover mover;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        streamOps = mock(StreamOperations.class);
        when(redisTemplate.opsForStream()).thenReturn(streamOps);
        store = mock(DeadLetterStore.class);
        when(store.archive(any(DeadLetterEntity.class))).thenReturn(true);
        meterRegistry = new SimpleMeterRegistry();
        BotConfigRegistry registry = new BotConfigRegistry() {
            @Override
            public Optional<BotRuntimeConfig> getBot(String botKey) {
                return Optional.empty();
            }

            @Override
            public Collection<BotRuntimeConfig> enabledBots() {
                return List.of(new BotRuntimeConfig("demo", BotType.SMART, "ww", null,
                        null, null, null, com.relaygate.config.ConnectionMode.WEBHOOK, null, null,
                        "http://agent-svc", "agent-key",
                        java.util.Set.of("text"), false, null, Map.of(), Map.of(), true));
            }

            @Override
            public boolean refreshNow() {
                return true;
            }
        };
        mover = new DeadLetterMover(redisTemplate, store, registry,
                new AuditLogger(true), new RelayMetrics(meterRegistry),
                new InstanceIdentity());
    }

    @Test
    @SuppressWarnings("unchecked")
    void idlePendingDeadLettersAreReclaimedAndArchived() {
        // 一条空闲 120s（> 回收阈值 60s）的 pending 死信
        PendingMessage pendingMessage = mock(PendingMessage.class);
        when(pendingMessage.getId()).thenReturn(RecordId.of("7-7"));
        when(pendingMessage.getElapsedTimeSinceLastDelivery()).thenReturn(Duration.ofSeconds(120));
        PendingMessages pending = mock(PendingMessages.class);
        when(pending.isEmpty()).thenReturn(false);
        when(pending.iterator()).thenReturn(List.of(pendingMessage).iterator());
        when(streamOps.pending(eq(DEAD_KEY), eq(DeadLetterMover.GROUP), any(Range.class), eq(50L)))
                .thenReturn(pending);

        MapRecord<String, Object, Object> record = StreamRecords.newRecord()
                .in(DEAD_KEY).withId(RecordId.of("7-7"))
                .ofMap(Map.of(
                        "payload", "{\"msgId\":\"m-9\",\"messageId\":\"mid-9\"}",
                        "fail_reason", "HTTP 500",
                        "retry_count", "3"));
        when(streamOps.claim(eq(DEAD_KEY), eq(DeadLetterMover.GROUP), anyString(),
                any(Duration.class), any(RecordId[].class)))
                .thenReturn(List.of(record));
        when(streamOps.read(any(org.springframework.data.redis.connection.stream.Consumer.class),
                any(org.springframework.data.redis.connection.stream.StreamReadOptions.class),
                any(org.springframework.data.redis.connection.stream.StreamOffset.class)))
                .thenReturn(null);
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenReturn(1L);

        mover.moveRound();

        // 回收的死信被归档（幂等键来自 payload）并 XACK+XDEL
        verify(store).archive(argThat(e -> "m-9".equals(e.getMsgId())
                && "mid-9".equals(e.getMessageId())
                && e.getRetryCount() == 3));
        verify(redisTemplate).execute(any(RedisScript.class), anyList(),
                eq(DeadLetterMover.GROUP), eq("7-7"));
        // PG 实际新增行 → new_total 计数（v2.11 步骤 19：面板/告警口径与表行数可对账）
        assertEquals(1d, meterRegistry.get("relay_deadletter_new_total")
                .tag("botKey", "demo").counter().count());
        assertEquals(1d, meterRegistry.get("relay_deadletter_archive_total")
                .tag("botKey", "demo").tag("result", "inserted").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void duplicateMsgIdCountsNoNewRow() {
        // 同 msgId 重复进死信流（WAL 重放/熔断反复场景）：ON CONFLICT DO NOTHING →
        // Updates=0 不算新增行——new_total 不计，只记 archive_total{result=exists}
        // （演练实测旧按次口径：面板 25.1 vs PG 恒 9 行）
        when(store.archive(any(DeadLetterEntity.class))).thenReturn(false);
        stubOneReclaimedPending();

        mover.moveRound();

        assertTrue(meterRegistry.getMeters().stream()
                        .noneMatch(m -> m.getId().getName().equals("relay_deadletter_new_total")),
                "PG 未新增行不计 new_total");
        assertEquals(1d, meterRegistry.get("relay_deadletter_archive_total")
                .tag("result", "exists").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void requeuedAfterReplayFailureIsVisible() {
        // v2.22 裁定一 A：重放后再失败——INSERT 零命中且行 status=replayed 被翻回 pending：
        // new_total 不计（非新增行）、archive_total{result=requeued} 可见、XACK+XDEL 照常
        when(store.archive(any(DeadLetterEntity.class))).thenReturn(false);
        when(store.requeueReplayed(any(DeadLetterEntity.class))).thenReturn(true);
        stubOneReclaimedPending();

        mover.moveRound();

        assertTrue(meterRegistry.getMeters().stream()
                        .noneMatch(m -> m.getId().getName().equals("relay_deadletter_new_total")),
                "回炉不新增行不计 new_total");
        assertEquals(1d, meterRegistry.get("relay_deadletter_archive_total")
                .tag("botKey", "demo").tag("result", "requeued").counter().count());
        verify(store).requeueReplayed(argThat(e -> "m-9".equals(e.getMsgId())
                && "HTTP 500".equals(e.getFailReason())
                && e.getRetryCount() == 3));
        verify(redisTemplate).execute(any(RedisScript.class), anyList(),
                eq(DeadLetterMover.GROUP), eq("7-7"));
    }

    /** 复用回收场景桩：一条空闲 120s 的 pending 死信被 XCLAIM 后归档 */
    @SuppressWarnings("unchecked")
    private void stubOneReclaimedPending() {
        PendingMessage pendingMessage = mock(PendingMessage.class);
        when(pendingMessage.getId()).thenReturn(RecordId.of("7-7"));
        when(pendingMessage.getElapsedTimeSinceLastDelivery()).thenReturn(Duration.ofSeconds(120));
        PendingMessages pending = mock(PendingMessages.class);
        when(pending.isEmpty()).thenReturn(false);
        when(pending.iterator()).thenReturn(List.of(pendingMessage).iterator());
        when(streamOps.pending(eq(DEAD_KEY), eq(DeadLetterMover.GROUP), any(Range.class), eq(50L)))
                .thenReturn(pending);
        MapRecord<String, Object, Object> record = StreamRecords.newRecord()
                .in(DEAD_KEY).withId(RecordId.of("7-7"))
                .ofMap(Map.of(
                        "payload", "{\"msgId\":\"m-9\",\"messageId\":\"mid-9\"}",
                        "fail_reason", "HTTP 500",
                        "retry_count", "3"));
        when(streamOps.claim(eq(DEAD_KEY), eq(DeadLetterMover.GROUP), anyString(),
                any(Duration.class), any(RecordId[].class)))
                .thenReturn(List.of(record));
        when(streamOps.read(any(org.springframework.data.redis.connection.stream.Consumer.class),
                any(org.springframework.data.redis.connection.stream.StreamReadOptions.class),
                any(org.springframework.data.redis.connection.stream.StreamOffset.class)))
                .thenReturn(null);
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenReturn(1L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void noPendingIsNoop() {
        PendingMessages pending = mock(PendingMessages.class);
        when(pending.isEmpty()).thenReturn(true);
        when(streamOps.pending(eq(DEAD_KEY), eq(DeadLetterMover.GROUP), any(Range.class), eq(50L)))
                .thenReturn(pending);
        when(streamOps.read(any(org.springframework.data.redis.connection.stream.Consumer.class),
                any(org.springframework.data.redis.connection.stream.StreamReadOptions.class),
                any(org.springframework.data.redis.connection.stream.StreamOffset.class)))
                .thenReturn(null);

        mover.moveRound();

        verify(store, org.mockito.Mockito.never()).archive(any(DeadLetterEntity.class));
    }
}
