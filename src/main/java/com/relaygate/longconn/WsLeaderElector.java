package com.relaygate.longconn;

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;

/**
 * per-bot 长连接选主：relay:wsleader:{botKey} SETNX lease（值=instanceId，TTL 15s）。
 *
 * <p>状态机 FOLLOWER/LEADER/FROZEN，tick() 由 LongConnManager 5s 驱动：
 * 持主者 Lua 续期（校验 value 防误续）；备侧 SETNX 抢主。<b>Redis 故障期 lease 冻结</b>——
 * 持主者续期失败保持连接+告警、不主动断连（否则 Redis 故障自我放大为连接失联且备侧无法补位）；
 * 恢复后 lease 收敛，平台踢连始终是唯一裁决。renew=0（lease 被抢）立即让主断连。</p>
 */
@Slf4j
public class WsLeaderElector {

    /** 角色 */
    public enum Role {FOLLOWER, LEADER, FROZEN}

    /** 选主回调（由 LongConnManager 实现） */
    public interface Callback {

        /** 抢主成功 → 起连接 */
        void onAcquired();

        /** 失主（lease 被抢/被踢/释放）→ 主动断连不重连；result ∈ lost/kicked/released */
        void onLost(String reason, String result);

        /** 进入冻结（续期失败） */
        void onFrozen();
    }

    /** 续期 Lua：value 匹配才续 TTL（防误续他者 lease） */
    static final String RENEW_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
                return 1
            end
            return 0
            """;

    /** 释放 Lua：value 匹配才 DEL（优雅让主防误删新主 lease） */
    static final String RELEASE_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                redis.call('DEL', KEYS[1])
                return 1
            end
            return 0
            """;

    private final String botKey;
    private final String leaseKey;
    private final String instanceId;
    private final StringRedisTemplate redisTemplate;
    private final Duration leaseTtl;
    private final Callback callback;
    private final DefaultRedisScript<Long> renewScript = new DefaultRedisScript<>(RENEW_LUA, Long.class);
    private final DefaultRedisScript<Long> releaseScript = new DefaultRedisScript<>(RELEASE_LUA, Long.class);

    private volatile Role role = Role.FOLLOWER;

    public WsLeaderElector(String botKey, String instanceId, StringRedisTemplate redisTemplate,
                           Duration leaseTtl, Callback callback) {
        this.botKey = botKey;
        this.leaseKey = com.relaygate.common.RedisKeys.wsLeader(botKey);
        this.instanceId = instanceId;
        this.redisTemplate = redisTemplate;
        this.leaseTtl = leaseTtl;
        this.callback = callback;
    }

    /** 当前角色 */
    public Role role() {
        return role;
    }

    /** 是否持主 */
    public boolean isLeader() {
        return role == Role.LEADER || role == Role.FROZEN;
    }

    /**
     * 选主 tick（每 5s）：备侧抢主 / 持主续期 / 冻结收敛。
     */
    public void tick() {
        switch (role) {
            case FOLLOWER -> followerTick();
            case LEADER, FROZEN -> leaderTick();
        }
    }

    private void followerTick() {
        Boolean acquired;
        try {
            acquired = redisTemplate.opsForValue().setIfAbsent(leaseKey, instanceId, leaseTtl);
        } catch (Exception e) {
            // Redis 故障：备侧静默不连（SETNX 失败无法判定，宁可不连不可错连）
            log.debug("抢主失败（Redis 不可用，静默等待）botKey={}: {}", botKey, e.getMessage());
            return;
        }
        if (Boolean.TRUE.equals(acquired)) {
            role = Role.LEADER;
            log.info("抢主成功 botKey={} lease={}", botKey, leaseKey);
            callback.onAcquired();
        }
    }

    private void leaderTick() {
        Long renewed;
        try {
            renewed = redisTemplate.execute(renewScript, List.of(leaseKey), instanceId,
                    String.valueOf(leaseTtl.toMillis()));
        } catch (Exception e) {
            if (role != Role.FROZEN) {
                role = Role.FROZEN;
                log.warn("续期失败进入冻结（保持连接，Redis 恢复后收敛）botKey={}: {}", botKey, e.getMessage());
                callback.onFrozen();
            }
            return;
        }
        if (renewed != null && renewed == 1) {
            if (role == Role.FROZEN) {
                log.info("冻结恢复续期成功 botKey={}", botKey);
            }
            role = Role.LEADER;
            return;
        }
        // renew=0：lease 已被他者持有（lease 误判后备 Pod 抢主成功，平台踢连构成 fence）
        yieldLeadership("lease 被他者持有（renew=0）", "lost");
    }

    /**
     * 被踢让主（disconnected_event 触发）：停续期 + best-effort 释放 + 回调失主。
     */
    public void forceYield() {
        if (role == Role.FOLLOWER) {
            return;
        }
        try {
            redisTemplate.execute(releaseScript, List.of(leaseKey), instanceId);
        } catch (Exception e) {
            log.debug("被踢释放 lease 失败（新主 lease 可能已就位）botKey={}: {}", botKey, e.getMessage());
        }
        yieldLeadership("被新连接踢掉（disconnected_event）", "kicked");
    }

    /**
     * 连接健康让主：持主者到 Redis 正常但 WS 断开重连失败持续超阈值——
     * 照常续 lease 会让备侧永远抢不到主（bot 失联而集群伪健康），故主动 DEL 让主（Lua 校验 value），
     * 备 Pod 接管试连；全网中断时切换无害空转。与 FROZEN 不冲突：冻结是 Redis 不通时不动。
     */
    public void unhealthyYield() {
        if (role != Role.LEADER) {
            return;   // FROZEN（Redis 不通）不走本路径——冻结语义是保持不动
        }
        try {
            redisTemplate.execute(releaseScript, List.of(leaseKey), instanceId);
        } catch (Exception e) {
            log.warn("健康让主释放失败（等 TTL 过期兜底）botKey={}: {}", botKey, e.getMessage());
        }
        yieldLeadership("WS 断开且重连失败持续超阈值（连接健康让主）", "unhealthy");
    }

    /** 优雅让主（发布/停机）：校验 value 才 DEL，立即释放 */
    public void gracefulRelease() {
        if (role == Role.FOLLOWER) {
            return;
        }
        try {
            redisTemplate.execute(releaseScript, List.of(leaseKey), instanceId);
        } catch (Exception e) {
            log.warn("优雅让主释放失败（等 TTL 过期兜底）botKey={}: {}", botKey, e.getMessage());
        }
        yieldLeadership("优雅让主（发布/停机）", "released");
    }

    /** 查询当前 lease 持有者（peer 转发寻址用；Redis 异常返回 null） */
    public String ownerInstanceId() {
        try {
            return redisTemplate.opsForValue().get(leaseKey);
        } catch (Exception e) {
            return null;
        }
    }

    private void yieldLeadership(String reason, String result) {
        role = Role.FOLLOWER;
        log.warn("让主 botKey={} reason={}", botKey, reason);
        callback.onLost(reason, result);
    }
}
