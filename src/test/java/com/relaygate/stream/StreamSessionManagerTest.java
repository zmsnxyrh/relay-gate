package com.relaygate.stream;

import com.relaygate.audit.AuditLogger;
import com.relaygate.archive.ArchiveRecorder;
import com.relaygate.common.RedisKeys;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.RelayProperties;
import com.relaygate.wal.DegradedState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 流式会话语义回归（2026-11-17 审查发现）：
 * 会话由占位时 create() 初始化后，append 对不存在的会话必须报 SESSION_NOT_FOUND
 * （此前 Lua 静默新建，错误码成死代码、过期会话被无感复活）；
 * send 收口：finish/finalAck 原子同写、会话不存在不新建、不归档、best-effort。
 */
class StreamSessionManagerTest {

    private StringRedisTemplate redisTemplate;
    private ArchiveRecorder archiveRecorder;
    private StreamSessionManager manager;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        archiveRecorder = mock(ArchiveRecorder.class);
        manager = new StreamSessionManager(new RelayProperties(), redisTemplate,
                new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry())),
                archiveRecorder,
                org.mockito.Mockito.mock(com.relaygate.queue.MessageIdIndex.class),
                org.mockito.Mockito.mock(com.relaygate.config.BotConfigRegistry.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void appendToMissingSessionFailsWithSessionNotFound() {
        // append Lua 对不存在会话返回 [-1,'0','']（v2.7 起 [len, prevFinish, content] 三元）
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any()))
                .thenReturn(java.util.List.of(-1L, "0", ""));
        RelayException e = assertThrows(RelayException.class,
                () -> manager.append("mid-1", "delta", false));
        assertEquals(ErrorCode.SESSION_NOT_FOUND, e.getErrorCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    void createSessionIsBestEffort() {
        // create 失败（Redis 抖动）不抛异常：拉取侧 busy 兜底，不得影响回调 ACK
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenThrow(new RuntimeException("Unable to connect to Redis"));
        manager.create("mid-2");   // 不抛即通过
    }

    @Test
    @SuppressWarnings("unchecked")
    void closeBySendMarksFinishedAndFinalAckedAgainstTheSessionKeyOnly() {
        // 40008 回归：send 以 stream 终帧定稿气泡后收口——单脚本原子置位（finish 与 finalAck 同写，
        // 防只写成一半被接管认领重新认领后补发空终帧）；会话不存在不新建（无 TTL 的孤儿键）
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenReturn(1L);
        manager.closeBySend("mid-4", "回答全文");
        ArgumentCaptor<RedisScript> script = ArgumentCaptor.forClass(RedisScript.class);
        ArgumentCaptor<List> keys = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<String> content = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> sentLen = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> lastTs = ArgumentCaptor.forClass(String.class);
        verify(redisTemplate).execute(script.capture(), keys.capture(),
                content.capture(), sentLen.capture(), lastTs.capture());
        assertEquals(List.of(RedisKeys.streamSession("mid-4")), keys.getValue());
        assertEquals("回答全文", content.getValue());
        assertEquals("12", sentLen.getValue(), "已全推字节数（UTF-8，与 Lua #content 同口径）");
        assertTrue(lastTs.getValue().chars().allMatch(Character::isDigit), "lastTs=毫秒时间戳");
        String lua = script.getValue().getScriptAsString();
        assertTrue(lua.contains("'finish', '1'"), lua);
        assertTrue(lua.contains("'finalAck', '1'"), lua);
        assertTrue(lua.contains("EXISTS"), "会话不存在须直接返回，不得新建");
        assertTrue(lua.indexOf("EXISTS") < lua.indexOf("HSET"), "先判存在再写");
        // 不归档：send 自身记 REPLY_SEND，同一回答不双留痕
        verifyNoInteractions(archiveRecorder);
    }

    @Test
    void closeBySendIsBestEffort() {
        // 收口置位失败（Redis 抖动）不抛：不得把已 ack 成功的 send 拖成失败
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any()))
                .thenThrow(new RuntimeException("Unable to connect to Redis"));
        assertDoesNotThrow(() -> manager.closeBySend("mid-5", "x"));
    }

    @Test
    void pullErrorFallsBackToFinishedEmpty() {
        // 拉取异常兜底：finish=true 空增量（气泡不悬挂）
        when(redisTemplate.execute(any(RedisScript.class), anyList())).thenThrow(new RuntimeException("boom"));
        StreamSessionManager.PullResult result = manager.pull("mid-3");
        assertEquals(false, result.exists());
        assertEquals(true, result.finish());
        assertEquals("", result.delta());
    }
}
