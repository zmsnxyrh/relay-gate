package com.relaygate.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * relay-gate 全局配置绑定（application*.yml 的 relay.* 段）。
 *
 * <p>生效方式：全局参数重启生效；bot 级配置运行时以 PG 为真身、
 * 30s 刷新热生效，本类中 {@link #bots} 仅作为「首次启动的种子 / DB 不可用时的兜底」来源。</p>
 */
@Data
@ConfigurationProperties(prefix = "relay")
public class RelayProperties {

    /** 单条消息大小上限（字节），超限回「消息过长」提示 */
    private int maxMessageSizeBytes = 64 * 1024;

    /** 限流四级漏斗配置 */
    private RateLimit rateLimit = new RateLimit();

    /** 主队列（Redis Stream）参数 */
    private Queue queue = new Queue();

    /** 本地 WAL 兜底参数 */
    private Wal wal = new Wal();

    /** 审计日志参数（JSONL 文件 → Promtail → Loki） */
    private Audit audit = new Audit();

    /** 流式会话参数 */
    private Stream stream = new Stream();

    /** 长连接接入参数（v2.5） */
    private Longconn longconn = new Longconn();

    /** 内容归档 */
    private Archive archive = new Archive();

    /** 运维 admin token（env 注入；留空则 admin 端点整体拒绝） */
    private String adminToken = "";

    /**
     * 流式会话参数（占位/append/拉取应答）。
     */
    @Data
    public static class Stream {

        /** 会话空闲自动 finish 阈值（秒）：防气泡悬挂 */
        private int idleFinishSeconds = 120;

        /** 会话 TTL 上限（小时，随 response_url 1h 口径） */
        private int sessionTtlHours = 1;
    }

    /** bot 配置（种子/兜底；运行时真身在 PG） */
    private List<Bot> bots = new ArrayList<>();

    /**
     * 长连接接入参数。
     */
    @Data
    public static class Longconn {

        /** 企微长连接网关（私有部署企业在管理端查看替换） */
        private String wsUrl = "wss://openws.work.weixin.qq.com";

        /** 心跳间隔（秒，官方建议 30s，cmd=ping 应用层帧） */
        private int heartbeatIntervalSeconds = 30;

        /** 超过该时长未收到任何 ack/响应帧即判死连接（秒，2.5 倍心跳间隔） */
        private int heartbeatDeadAfterSeconds = 75;

        /** 重连退避基数（秒）：1s/2s/4s…指数递增 */
        private int reconnectBaseDelaySeconds = 1;

        /** 重连退避上限（秒） */
        private int reconnectMaxDelaySeconds = 30;

        /** per-bot 选主 lease TTL（秒） */
        private int leaseTtlSeconds = 15;

        /** 出站帧等待 ack 超时（秒） */
        private int requestTimeoutSeconds = 10;

        /** 流式推送节流间隔（毫秒） */
        private int pushThrottleMillis = 3000;

        /** 流式推送器取样间隔（毫秒） */
        private int pushTickMillis = 500;

        /** 流式会话总时长硬限（秒，平台 10min 自动结束，提前主动收尾） */
        private int sessionMaxDurationSeconds = 600;

        /** longconn bot 投递ID索引 TTL（小时） */
        private int indexTtlHours = 24;

        /** 多 Pod peer 转发地址模板（{instanceId} 占位，如 http://{instanceId}.relay-gate-hs:7777；空=单实例模式不转发） */
        private String peerUrlTemplate = "";

        /** 流式帧 content 上限（字节，官方 20480；全量语义下累计超限截尾强制收尾） */
        private int streamContentMaxBytes = 20480;

        /** 连接健康让主阈值（秒）：持主者 WS 断开且重连失败持续超此值 → 主动让主。
         *  语义边界：Redis 通 + 企微持续不通才让主（Redis 不通走 lease 冻结不动）；退避上限 30s < 60s，判定前已充分尝试重连 */
        private int unhealthyYieldSeconds = 60;
    }

    /** 内容归档配置 */
    @Data
    public static class Archive {

        /** 归档 JSONL 目录（与 WAL 同卷不同目录；local 相对路径、prd 用 PVC 绝对路径） */
        private String dir = "./data/archive";

        /** fail-closed（默认 false）：true 时入站归档写失败 → 消息按拦截处理回提示（合规极端场景） */
        private boolean failClosed = false;

        /** 搬运工周期（毫秒） */
        private int shipIntervalMillis = 5000;

        /** 搬运批量（行） */
        private int shipBatch = 500;

        /** ES 地址（容器内互联 relay-es:9200；local 连服务器宿主映射端口） */
        private String esUrl = "http://relay-es:9200";
    }

    /** 全局提示文案默认值（key 见 PromptKey；per-bot prompts 覆盖优先于此） */
    private Map<String, String> promptDefaults = new HashMap<>();

    /**
     * 四级限流漏斗：全局 → botKey → chatId → userId，任一超限即拦截。
     * 单聊无 chatId 时跳过 chatId 层直接落 userId 层。
     */
    @Data
    public static class RateLimit {

        /** 是否启用限流 */
        private boolean enabled = true;

        /** Redis 不可用降级时，本地内存令牌桶每实例配额（条/秒） */
        private int localFallbackPerInstance = 500;

        /** 全局级限流（默认值，压测后调优） */
        private Rate global = new Rate(500, 1000);

        /** bot 级限流 */
        private Rate bot = new Rate(100, 200);

        /** 群级限流 */
        private Rate chat = new Rate(10, 20);

        /** 用户级限流 */
        private Rate user = new Rate(2, 4);
    }

    /** 单级令牌桶参数 */
    @Data
    public static class Rate {

        /** 稳态速率（条/秒） */
        private int rate;

        /** 突发容量（条） */
        private int burst;

        public Rate() {
        }

        public Rate(int rate, int burst) {
            this.rate = rate;
            this.burst = burst;
        }
    }

    /** 队列参数 */
    @Data
    public static class Queue {

        /** stream MAXLEN（纯理论兜底；高水位分流后修剪永不触发） */
        private long maxLength = 100000;

        /** 高水位比例：积压达 maxLength×该比例即停止 XADD、新消息走 WAL */
        private double highWatermarkRatio = 0.8;

        /** 低水位：积压消化至该值以下恢复直写与 WAL 重放 */
        private long lowWatermark = 40000;

        /** agent 投递失败最大重试次数，超过进死信 */
        private int maxRetries = 3;

        /** 投递重试退避序列（秒），钉死 1s/2s/4s 与重排窗口联动 */
        private List<Integer> retryBackoffSeconds = List.of(1, 2, 4);

        /** XCLAIM 回收空闲阈值（秒）：须大于最坏持有 37s（3×10s 投递超时+1+2+4s 退避）防误抢退避中消息致双投/乱序；代价是崩溃接管延迟略超 30s 重排窗口 */
        private int xclaimMinIdleSeconds = 45;

        /**
         * 每 bot 投递并发分片数（容量修复①，2026-11-20）：chatId 分片、片间并行、片内串行——
         * 串行域统一 (botKey, chatId)，主循环与 XCLAIM 接管共用同片 FIFO 与同一并发预算；
         * 0=回退旧串行路径（读循环 inline 逐条）。单 bot 吞吐天花板 ≈ 并发数/RTT（S1 实测串行 ~104/s）。
         */
        private int deliverConcurrencyPerBot = 8;

        /** XADD 后 WAIT 副本确认数 */
        private int waitReplicas = 1;

        /** WAIT 超时（毫秒，建议 200~500）：超时按 XADD 成功处理——消息已落主节点 AOF always，不回退重试（防拖垮 5s ACK 窗口） */
        private int waitTimeoutMillis = 300;
    }

    /** WAL 参数 */
    @Data
    public static class Wal {

        /** WAL 目录（prd 必须落 PVC，禁止容器临时盘） */
        private String dir = "./data/wal";

        /** 单文件滚动大小上限（MB） */
        private int maxFileSizeMb = 64;

        /** 恢复探测重放间隔（秒） */
        private int replayProbeIntervalSeconds = 30;
    }

    /** 审计参数 */
    @Data
    public static class Audit {

        /** 审计 JSONL 目录（prd 与 WAL 同卷不同目录，供 Promtail 采集进 Loki） */
        private String dir = "./data/audit";
    }

    /**
     * 单个机器人配置（per-bot 路由）。
     * 凭证字段（secret/token/aesKey）在种子 yaml 与 PG bot_config 行中均为 AES-GCM 密文（同构），
     * 进程内以 ${ENV} 注入的主密钥解密后使用。
     */
    @Data
    public static class Bot {

        /** 机器人唯一标识（路由命名空间；去重键/限流键均含它） */
        private String botKey;

        /** 协议类型 */
        private BotType type;

        /** 企业 CorpID（自建应用加解密校验用；智能机器人 receiveid 传空字符串） */
        private String corpId;

        /** 自建应用 agentId（智能机器人不配置） */
        private String agentId;

        /** 自建应用 secret（种子/DB 中为 AES-GCM 密文） */
        private String secret;

        /** 回调验签 token（种子/DB 中为 AES-GCM 密文；禁止明文进 git） */
        private String token;

        /** 回调加解密 EncodingAESKey，43 位（种子/DB 中为 AES-GCM 密文；禁止明文进 git） */
        private String aesKey;

        /** 接入模式（webhook|longconn） */
        private ConnectionMode connectionMode = ConnectionMode.WEBHOOK;

        /** 长连接 BotID（官方后台「API 模式-长连接」获取；longconn 模式必填） */
        private String wsBotId;

        /** 长连接专用 Secret（种子/DB 中为 AES-GCM 密文） */
        private String wsSecret;

        /** agent 内网地址（内网直连） */
        private String agentBaseUrl;

        /** 调用 agent 的 API key（${ENV} 注入） */
        private String agentApiKey;

        /** 消息类型白名单（多媒体 v1 不放行） */
        private Set<String> allowedMsgTypes = new HashSet<>(Set.of("text"));

        /** 是否启用流式回复（仅智能机器人有效） */
        private boolean streaming = false;

        /** 推送用 webhook 地址（可选；仅内部群） */
        private String webhookUrl;

        /** chatId→webhookUrl 映射（push webhook 通道寻址） */
        private Map<String, String> chatTargets = new HashMap<>();

        /** 提示文案覆盖（key：超长/繁忙/失败 等） */
        private Map<String, String> prompts = new HashMap<>();
    }
}
