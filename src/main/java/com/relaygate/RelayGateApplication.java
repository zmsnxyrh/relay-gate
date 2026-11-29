package com.relaygate;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * relay-gate 启动入口：企微消息中转网关。
 * 只保障消息投递，不做业务处理——业务存储、会话上下文归 agent。
 */
@EnableScheduling
@SpringBootApplication
@ConfigurationPropertiesScan
public class RelayGateApplication {

    public static void main(String[] args) {
        SpringApplication.run(RelayGateApplication.class, args);
    }
}
