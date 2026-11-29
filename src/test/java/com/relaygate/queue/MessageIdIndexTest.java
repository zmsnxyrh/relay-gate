package com.relaygate.queue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.config.BotType;
import com.relaygate.config.RelayProperties;
import com.relaygate.core.model.UnifiedMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 投递ID 索引单测：webhook/longconn 条目与 TTL 分流。
 */
@ExtendWith(MockitoExtension.class)
class MessageIdIndexTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    private MessageIdIndex index;

    @BeforeEach
    void setUp() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        index = new MessageIdIndex(redisTemplate, new RelayProperties());
    }

    @Test
    void webhookEntryUsesOneHourTtl() throws Exception {
        index.store(msg("mid-1", null));
        ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
        verify(valueOps).set(eq("relay:msgid:mid-1"), value.capture(), eq(Duration.ofHours(1)));
        JsonNode node = new ObjectMapper().readTree(value.getValue());
        assertEquals("webhook", node.path("mode").asText());
        assertEquals("demo", node.path("botKey").asText());
    }

    @Test
    void longconnEntryCarriesReqIdAndSessionAddressingWith24hTtl() throws Exception {
        index.store(msg("mid-2", "req-9"));
        ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
        verify(valueOps).set(eq("relay:msgid:mid-2"), value.capture(), eq(Duration.ofHours(24)));
        JsonNode node = new ObjectMapper().readTree(value.getValue());
        assertEquals("longconn", node.path("mode").asText());
        assertEquals("req-9", node.path("reqId").asText());
        assertEquals("chat-1", node.path("chatId").asText());
        assertEquals("user-1", node.path("userId").asText());
    }

    private static UnifiedMessage msg(String messageId, String reqId) {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat-1", "user-1",
                "text", "hi", "m-1", messageId, null, null, reqId, "raw", 1700000000L, null);
    }
}
