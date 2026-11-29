package com.relaygate.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * 按域独立调度器（回归 BUG-B，2026-11-20；域划分与动机见 {@link SchedulingDomains}）。
 * 平台线程 + 小池：阻塞只占本域线程，jstack 可见；ErrorHandler 兜底未捕获 Throwable。
 * 不等待任务完成即关闭（waitForTasksToCompleteOnShutdown=false）——优雅停机由各组件
 * 自理（如 StreamConsumer @PreDestroy drain in-flight 25s），防单个挂起任务拖住 JVM 退出。
 */
@Slf4j
@Configuration
public class SchedulingIsolationConfig {

    /** 消费/队列/WAL 域（Redis 下游） */
    @Bean(SchedulingDomains.QUEUE)
    public ThreadPoolTaskScheduler queueScheduler() {
        return newScheduler("sched-queue-", 2);
    }

    /** 长连接/流式域（WS+Redis 下游） */
    @Bean(SchedulingDomains.LONGCONN)
    public ThreadPoolTaskScheduler longconnScheduler() {
        return newScheduler("sched-longconn-", 2);
    }

    /** 归档搬运域（ES+文件 IO 下游） */
    @Bean(SchedulingDomains.ARCHIVE)
    public ThreadPoolTaskScheduler archiveScheduler() {
        return newScheduler("sched-archive-", 1);
    }

    /** 配置/观测域（PG+内存） */
    @Bean(SchedulingDomains.HOUSEKEEPING)
    public ThreadPoolTaskScheduler housekeepingScheduler() {
        return newScheduler("sched-housekeeping-", 2);
    }

    private static ThreadPoolTaskScheduler newScheduler(String prefix, int poolSize) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(poolSize);
        scheduler.setThreadNamePrefix(prefix);
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setWaitForTasksToCompleteOnShutdown(false);
        // 未捕获 Throwable 兜底：记 ERROR 不外抛——fixed-delay 任务异常逃逸会静默终止后续触发链，
        // 恰是 BUG-B 假说②（工人静默死亡）的形态之一；按域前缀落日志便于归域
        scheduler.setErrorHandler(t -> log.error("调度任务未捕获异常 domain={} thread={}:",
                prefix, Thread.currentThread().getName(), t));
        return scheduler;
    }
}
