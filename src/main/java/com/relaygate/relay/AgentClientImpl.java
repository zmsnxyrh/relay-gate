package com.relaygate.relay;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.core.model.UnifiedMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * agent 投递实现：RestClient（连接 3s / 读 10s）+ Resilience4j per-bot 熔断
 * （注册中心/参数见 {@link AgentBreakers}，v2.11 步骤 19 修复配置缺陷）。
 *
 * <p>重试不放在本层（消费侧按 1s/2s/4s 钉死退避统一编排）；熔断开启期间投递快速失败进入退避/死信流程。</p>
 */
@Slf4j
@Component
public class AgentClientImpl implements AgentClient {

    /** 投递路径 */
    static final String DELIVER_PATH = "/api/wecom/message";

    /** 鉴权头 */
    static final String API_KEY_HEADER = "X-Api-Key";

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 连接超时 */
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(3);

    /** 读超时 */
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(10);

    /** RestClient 缓存（key=botKey|baseUrl） */
    private final Map<String, RestClient> clients = new ConcurrentHashMap<>();

    /** 熔断注册中心（per-bot；bean 注入，与观测组件共用同一实例） */
    private final CircuitBreakerRegistry breakerRegistry;

    public AgentClientImpl(CircuitBreakerRegistry agentBreakerRegistry) {
        this.breakerRegistry = agentBreakerRegistry;
    }

    @Override
    public void deliver(BotRuntimeConfig bot, UnifiedMessage message) {
        CircuitBreaker breaker = breakerRegistry.circuitBreaker(AgentBreakers.PREFIX + bot.botKey());
        try {
            // executeCallable 允许检查异常穿透，原始异常类型保留供下方分支转类型化错误
            breaker.executeCallable(() -> {
                doDeliver(bot, message);
                return null;
            });
        } catch (io.github.resilience4j.circuitbreaker.CallNotPermittedException e) {
            throw new RelayException(ErrorCode.DELIVER_FAILED,
                    "botKey=" + bot.botKey() + " 熔断开启中（agent 持续失败）", e);
        } catch (RestClientResponseException e) {
            throw new RelayException(ErrorCode.DELIVER_FAILED,
                    "botKey=" + bot.botKey() + " HTTP " + e.getStatusCode().value(), e);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.DELIVER_FAILED,
                    "botKey=" + bot.botKey() + " " + e.getClass().getSimpleName() + ": " + e.getMessage(), e);
        }
    }

    /** 实际 HTTP 调用（2xx 即成功，异常原样上抛计入熔断统计） */
    private void doDeliver(BotRuntimeConfig bot, UnifiedMessage message) throws Exception {
        RestClient client = clients.computeIfAbsent(bot.botKey() + "|" + bot.agentBaseUrl(), k -> build());
        client.post()
                .uri(bot.agentBaseUrl() + DELIVER_PATH)
                .header(API_KEY_HEADER, bot.agentApiKey() == null ? "" : bot.agentApiKey())
                .contentType(MediaType.APPLICATION_JSON)
                .body(deliveryBody(bot, message))
                .retrieve()
                .toBodilessEntity();
    }

    /**
     * 构造投递体 JSON：整 record 序列化后剔除 responseUrl—— 项目约定「response_url 不外传
     * agent」。剔除仅限投递序列化：record 级 @JsonIgnore 会连带抹掉 WAL/死信行内该字段，
     * send 通道按 messageId 反查的重放补索引即断链。
     * corpId 覆写（v2.22 裁定二 A）：投递体 corpId 取投递时当前 bot 配置——非空覆写入站快照、
     * 空则保留快照。下游幂等键含 corpId 且非空校验 400，bot 中途补配后此前入队消息不再以空串
     * 投递烧死信；换值重放=下游新幂等键=换租户重新受理。与 responseUrl
     * 剔除同款「仅投递序列化层」：record/WAL/死信 payload/归档保留入站快照。
     */
    static String deliveryBody(BotRuntimeConfig bot, UnifiedMessage message) {
        ObjectNode body = (ObjectNode) MAPPER.valueToTree(message);
        body.remove("responseUrl");
        String currentCorpId = bot.corpId();
        if (currentCorpId != null && !currentCorpId.isBlank()) {
            body.put("corpId", currentCorpId);
        }
        return body.toString();
    }

    private RestClient build() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) CONNECT_TIMEOUT.toMillis());
        factory.setReadTimeout((int) READ_TIMEOUT.toMillis());
        return RestClient.builder().requestFactory(factory).build();
    }
}
