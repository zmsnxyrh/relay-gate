package com.relaygate.common;

import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.util.HexFormat;

/**
 * 实例标识：stream 消费者名后缀（K8s 下取 HOSTNAME=Pod 名，本地随机）。
 */
@Component
public class InstanceIdentity {

    /** 实例 ID */
    private String instanceId;

    @PostConstruct
    void init() {
        String host = System.getenv("HOSTNAME");
        if (host != null && !host.isBlank()) {
            instanceId = host;
            return;
        }
        byte[] rnd = new byte[4];
        new SecureRandom().nextBytes(rnd);
        instanceId = HexFormat.of().formatHex(rnd);
    }

    /** 实例 ID */
    public String id() {
        return instanceId;
    }
}
