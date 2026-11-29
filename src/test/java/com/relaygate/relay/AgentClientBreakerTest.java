package com.relaygate.relay;

import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.config.ConnectionMode;
import com.relaygate.core.model.UnifiedMessage;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 熔断配置与自愈回归（v2.11 步骤 19）：
 * 演练实测熔断 15h+ 不自愈（重启才恢复）。两项关键修复固化：
 * ① minimumNumberOfCalls 显式=5（默认 100 > 滑动窗口 20，正常流量永打不开——
 *    演练中靠 WAL 死循环灌满 100 次才打开）；
 * ② 恢复后自动 OPEN→HALF_OPEN→试验成功→CLOSED，无需重启
 *    （automaticTransitionFromOpenToHalfOpen=true + waitDuration 到期自动转半开）。
 */
class AgentClientBreakerTest {

    /** 本地 mock agent（JDK HttpServer） */
    private HttpServer server;

    /** 对端健康开关 */
    private final AtomicBoolean healthy = new AtomicBoolean(true);

    /** 快速自愈配置（waitDuration 300ms 加速验证；其余参数与生产同源） */
    private CircuitBreakerRegistry registry;

    private AgentClientImpl client;

    private BotRuntimeConfig bot;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(AgentClientImpl.DELIVER_PATH, exchange -> {
            int code = healthy.get() ? 200 : 500;
            exchange.sendResponseHeaders(code, -1);
            exchange.close();
        });
        server.start();
        registry = CircuitBreakerRegistry.of(AgentBreakers.config(Duration.ofMillis(300)));
        client = new AgentClientImpl(registry);
        bot = new BotRuntimeConfig("demo", BotType.SMART, "ww", null, null, null, null,
                ConnectionMode.WEBHOOK, null, null,
                "http://127.0.0.1:" + server.getAddress().getPort(), "agent-key",
                Set.of("text"), false, null, Map.of(), Map.of(), true);
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    private UnifiedMessage msg() {
        return new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user", "text",
                "内容", "m-1", "mid-1", null, null, null, "raw", 1700000000L, null);
    }

    @Test
    void deliveryBodyDropsResponseUrlAndCarriesTsSource() {
        //  项目约定「response_url 不外传 agent」：仅投递序列化剔除——record 级 @JsonIgnore 会连带抹掉
        // WAL/死信行内该字段（send 通道 messageId 反查依赖），故局部剔除；tsSource（v2.18）随投递体透传
        UnifiedMessage m = new UnifiedMessage("demo", BotType.SMART, "ww", "chat", "user", "text",
                "内容", "m-1", "mid-1", null, "https://one-time-resp", null, "raw", 1700000000L, null);
        String body = AgentClientImpl.deliveryBody(bot, m);
        assertTrue(body.endsWith("\"ts\":1700000000,\"tsSource\":\"relay_ingest\"}"),
                "tsSource 恒非空、小写、紧跟 ts 之后: " + body);
        assertTrue(!body.contains("responseUrl"), "response_url 不外传 agent: " + body);
    }

    @Test
    void deliveryBodyOverwritesCorpIdWithCurrentConfig() {
        // v2.22 裁定二 A：bot 中途补配 corpId——入站快照为空串的存量消息，投递体带当前配置值
        // （下游幂等键 corpId+botKey+msgId，空串=键污染+非空校验 400）
        UnifiedMessage m = new UnifiedMessage("demo", BotType.SMART, "", "chat", "user", "text",
                "内容", "m-1", "mid-1", null, null, null, "raw", 1700000000L, null);
        String body = AgentClientImpl.deliveryBody(bot, m);
        assertTrue(body.contains("\"corpId\":\"ww\""), "投递体 corpId=投递时当前配置: " + body);
    }

    @Test
    void deliveryBodyKeepsSnapshotWhenCurrentConfigBlank() {
        // 当前配置无 corpId：保留入站快照（历史快照不因配置缺失被抹空）
        BotRuntimeConfig noCorp = new BotRuntimeConfig("demo", BotType.SMART, "", null, null, null, null,
                ConnectionMode.WEBHOOK, null, null,
                "http://127.0.0.1:1", "agent-key",
                Set.of("text"), false, null, Map.of(), Map.of(), true);
        String body = AgentClientImpl.deliveryBody(noCorp, msg());
        assertTrue(body.contains("\"corpId\":\"ww\""), "当前配置空保留入站快照: " + body);
    }

    @Test
    void stormOpensBreakerAtMinimumCalls() {
        healthy.set(false);
        CircuitBreaker breaker = registry.circuitBreaker(AgentBreakers.PREFIX + "demo");
        for (int i = 0; i < AgentBreakers.MINIMUM_NUMBER_OF_CALLS - 1 && breaker.getState() == CircuitBreaker.State.CLOSED; i++) {
            assertThrows(RelayException.class, () -> client.deliver(bot, msg()));
        }
        assertEquals(CircuitBreaker.State.CLOSED, breaker.getState(),
                "未满最小样本数（默认 100 缺陷修复点：现在=5）不打开");
        assertThrows(RelayException.class, () -> client.deliver(bot, msg()));
        assertEquals(CircuitBreaker.State.OPEN, breaker.getState(),
                AgentBreakers.MINIMUM_NUMBER_OF_CALLS + " 次失败即打开");
        // OPEN 期投递映射为类型化失败且明示熔断（消费侧进退避/死信，不再打下游）
        RelayException denied = assertThrows(RelayException.class, () -> client.deliver(bot, msg()));
        assertTrue(denied.getMessage().contains("熔断"), "CallNotPermitted 映射为「熔断开启中」: " + denied.getMessage());
    }

    @Test
    void breakerSelfHealsAfterRecoveryWithoutRestart() throws Exception {
        // 打开（风暴）
        healthy.set(false);
        CircuitBreaker breaker = registry.circuitBreaker(AgentBreakers.PREFIX + "demo");
        for (int i = 0; i < AgentBreakers.MINIMUM_NUMBER_OF_CALLS + 2
                && breaker.getState() != CircuitBreaker.State.OPEN; i++) {
            assertThrows(RelayException.class, () -> client.deliver(bot, msg()));
        }
        assertEquals(CircuitBreaker.State.OPEN, breaker.getState());

        // 对端恢复 → 不重启：waitDuration(300ms) 到期自动转半开，试验成功 → 闭合
        healthy.set(true);
        long deadline = System.currentTimeMillis() + 5_000;
        while (breaker.getState() != CircuitBreaker.State.CLOSED && System.currentTimeMillis() < deadline) {
            try {
                client.deliver(bot, msg());
            } catch (RelayException e) {
                Thread.sleep(100);
            }
        }
        assertEquals(CircuitBreaker.State.CLOSED, breaker.getState(),
                "恢复后 ≤ waitDuration + 少量试验内自动闭合（演练 15h+ 不自愈的修复）");
    }
}
