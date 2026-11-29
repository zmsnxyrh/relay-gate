package com.relaygate.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.audit.AuditLogger;
import com.relaygate.common.metrics.RelayMetrics;
import com.relaygate.config.BotType;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import com.relaygate.wal.DegradedState;
import com.relaygate.wal.WalWriter;
import io.lettuce.core.output.CommandOutput;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * XADD 后 WAIT 1 语义单测：不足额/超时/异常一律按成功处理
 * （XADD 已成功、主 AOF always 已落），不回退 WAL 不重试。
 */
@ExtendWith(MockitoExtension.class)
class RedisMessageProducerWaitTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private StreamOperations<String, Object, Object> streamOps;

    @Mock
    private LettuceConnection connection;

    @Mock
    private WalWriter walWriter;

    private RelayProperties properties;

    private RedisMessageProducer producer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        properties = new RelayProperties();
        properties.getQueue().setWaitReplicas(1);
        properties.getQueue().setWaitTimeoutMillis(300);
        lenient().when(redisTemplate.opsForStream()).thenReturn(streamOps);
        // 生产代码静态绑定 add(MapRecord) 重载（非 add(Record)），stub 须同重载才命中
        lenient().when(streamOps.add(any(org.springframework.data.redis.connection.stream.MapRecord.class)))
                .thenReturn(RecordId.of("1-1"));
        lenient().when(redisTemplate.execute(any(RedisCallback.class)))
                .thenAnswer(inv -> ((RedisCallback<Long>) inv.getArgument(0)).doInRedis(connection));
        producer = new RedisMessageProducer(redisTemplate, properties,
                walWriter, new DegradedState(new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry())),
                new MessageIdIndex(redisTemplate, properties),
                new AuditLogger(true), new RelayMetrics(new SimpleMeterRegistry()));
    }

    @Test
    void waitAckedByReplicaTreatedAsSuccess() {
        when(connection.execute(eq("WAIT"), any(CommandOutput.class),
                any(byte[].class), any(byte[].class))).thenReturn(1L);
        MessageProducer.EnqueueResult result = producer.enqueue(msg());
        assertFalse(result.viaWal());
    }

    @Test
    void waitTimeoutTreatedAsSuccessNotWal() {
        // 超时（0 副本确认）：按成功处理——主 AOF always 已落，不回退 WAL
        when(connection.execute(eq("WAIT"), any(CommandOutput.class),
                any(byte[].class), any(byte[].class))).thenReturn(0L);
        MessageProducer.EnqueueResult result = producer.enqueue(msg());
        assertFalse(result.viaWal());
    }

    @Test
    void waitExceptionTreatedAsSuccessNotWal() {
        when(connection.execute(eq("WAIT"), any(CommandOutput.class),
                any(byte[].class), any(byte[].class)))
                .thenThrow(new RuntimeException("connection reset"));
        MessageProducer.EnqueueResult result = producer.enqueue(msg());
        assertFalse(result.viaWal());   // XADD 已成功：WAIT 异常不得触发降级重写
    }

    @Test
    void waitDisabledSkipsReplicationCall() {
        properties.getQueue().setWaitReplicas(0);
        producer.enqueue(msg());
        verify(redisTemplate, never()).execute(any(RedisCallback.class));
        verify(connection, never()).execute(anyString(), any(CommandOutput.class),
                any(byte[].class), any(byte[].class));
    }

    private static UnifiedMessage msg() {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user", "text",
                "hi", "m-1", "mid-1", null, null, null, "raw", 1700000000L, null);
    }
}
