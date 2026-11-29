package com.relaygate.config;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * WAIT 副本确认前置自检：Redis WAIT 按「当前客户端会话」统计副本确认，
 * XADD 与 WAIT 须经同一连接——Lettuce 默认共享原生连接（shareNativeConnection）成立；
 * 启用连接池（spring.data.redis.lettuce.pool）即改每操作借还连接，WAIT 结果不可靠。
 *
 * <p>{@code relay.queue.wait-replicas > 0}（生产主路径）且检测到池化配置 → fail fast，
 * 防止 WAIT 静默失效（消息已 ACK 但无副本确认，复制尾窗重新打开）。单节点联调
 * {@code wait-replicas: 0} 下池化无害、不误伤。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WaitPreconditionCheck {

    /** 池化开关属性（commons-pool2 启用即池化） */
    static final String POOL_ENABLED_PROPERTY = "spring.data.redis.lettuce.pool.enabled";

    private final RelayProperties relayProperties;

    private final Environment environment;

    @PostConstruct
    void verify() {
        int replicas = relayProperties.getQueue().getWaitReplicas();
        if (replicas <= 0) {
            log.info("WAIT 副本确认已关闭（wait-replicas={}，单节点联调口径）", replicas);
            return;
        }
        String poolEnabled = environment.getProperty(POOL_ENABLED_PROPERTY);
        if ("true".equalsIgnoreCase(poolEnabled)) {
            throw new IllegalStateException(String.format(
                    "启动自检失败：relay.queue.wait-replicas=%d 要求 XADD 与 WAIT 同连接（Lettuce 共享原生连接），"
                            + "但 %s=true 启用了连接池。"
                            + "关闭池化或设 wait-replicas=0（仅单节点联调）",
                    replicas, POOL_ENABLED_PROPERTY));
        }
        log.info("WAIT 前置自检通过：wait-replicas={}，Lettuce 未池化（共享原生连接，XADD/WAIT 同会话）",
                replicas);
    }
}
