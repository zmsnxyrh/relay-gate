package com.relaygate.longconn;

import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 生产定时实现：共享调度池（虚拟线程）承载全部长连接的心跳/重连定时任务
 * （任务本身只做入队/状态检查，毫秒级完成，个位数连接规模下共享池足够）。
 */
@Component
public class SystemTiming implements WsBotConnection.Timing {

    /** 共享调度池 */
    private static final ScheduledExecutorService POOL = Executors.newScheduledThreadPool(
            2, Thread.ofVirtual().name("ws-timing-", 0).factory());

    @Override
    public long nowMillis() {
        return System.currentTimeMillis();
    }

    @Override
    public Cancellable schedule(long delayMillis, Runnable task) {
        return wrap(POOL.schedule(task, delayMillis, TimeUnit.MILLISECONDS));
    }

    @Override
    public Cancellable scheduleAtFixedRate(long periodMillis, Runnable task) {
        return wrap(POOL.scheduleAtFixedRate(task, periodMillis, periodMillis, TimeUnit.MILLISECONDS));
    }

    private static Cancellable wrap(ScheduledFuture<?> future) {
        return () -> future.cancel(false);
    }
}
