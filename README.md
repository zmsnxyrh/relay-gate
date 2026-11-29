# relay-gate — 企微智能机器人消息网关

**企业微信 ⇄ 你的智能体服务之间的高可靠消息网关。只保障投递与回复通道，不做业务。**

> English: A reliable message gateway between WeCom (企业微信) smart bots / self-built apps and your
> agent / LLM backend. Delivery guarantees only — no business logic.

你的 Agent 后端生成一条回复动辄数十秒，而企微回调要求 **5 秒内应答**（超时断连并重试，3 次后丢弃）。
直连 = 消息被丢弃 + 同一业务被重复执行。relay-gate 的存在理由，就是替业务扛下企微平台的所有不变式
——5 秒应答、回调验签、防重放、限频、凭证管理、流式气泡——让业务只需要面对一个内网 JSON 契约。

## 特性

- **双协议接入**：智能机器人长连接（WebSocket，多 Pod 抢主容灾）+ 自建应用 webhook（AES 验签解密）
- **流式回复**：下游按增量片段追加，网关累积后按平台「全量替换」语义推送气泡（见
  [docs/协议行为实录.md](docs/协议行为实录.md)——这个坑我们替你踩过了）
- **可靠投递 at-least-once**：Redis Stream 队列，XADD 成功才 ACK 企微；失败退避重试 [1,2,4]s；
  死信归档（PG 全文）+ 管理台重放（msgId 幂等防双投）；Redis 故障降级时本地 WAL 兜底，延迟但不丢
- **回复三通道**：`/api/v1/stream`（流式 append）· `/api/v1/send`（一次性回复）· `/api/v1/push`（主动推送）
- **入站防线**：验签、防重放（±5min）、msgid 去重、消息类型白名单、单条 ≤64KB、四级限流（全局 500 条/s）
- **全量审计**：ES 内容归档（JSONL→ES Shipper，3 年）+ 逐帧出站审计事件（Loki 可查）
- **可观测**：Prometheus 指标、Grafana 看板、5 条核心告警、健康探针

## 架构

```
企微云端 ⇄(回调/长连接 WS)⇄ relay-gate ⇄(①投递)⇄ 你的智能体服务
                                      ⇊(②回复三通道 API)     ⇊
                                    企微用户            （业务系统）

入站管道：验签 → 防重放 → msgid 去重 → 白名单 → 大小校验 → 限流 → 审计 → 入队 → ACK
可靠队列：Redis Sentinel（WAIT 副本确认）+ WAL 兜底 + 死信归档可重放
```

## 快速开始

```bash
# 1. 起中间件（PG + Redis 哨兵 + ES + 可观测栈，按需选集）
cd deploy/test-env && docker compose -f docker-compose.yml up -d      # 最小集
#   全量集（含 ES/SeaweedFS/可观测）：docker-compose.full.yml

# 2. 构建与启动（local profile 自动播种 3 个 demo bot，占位凭证）
mvn clean package
source .env   # RELAY_PG_PASSWORD / RELAY_REDIS_PASSWORD 等（见 .env.example）
java -jar target/relay-gate-*.jar --spring.profiles.active=local

# 3. 起企微侧 mock（手写长连接 WS 服务端 + webhook 回调 mock）
python3 tools/mock_wecom_ws.py &          # 长连接 mock（9101）
python3 tools/mock_agent.py &             # 下游智能体 mock（9001）

# 4. 端到端验证
python3 tools/run_e2e.py all --relay http://127.0.0.1:7777 --api-key demo-agent-key
```

更多细节（环境变量、凭证加密、配置）见 [docs/deploy.md](docs/deploy.md)。

## 对接你的服务

下游只需实现**一个**收消息接口 + 调**三个**回复 API：

```
POST {你的baseUrl}/api/wecom/message     # 收投递（X-Api-Key 鉴权，快速 2xx，慢业务自行异步）
POST {gateway}/api/v1/stream/{messageId}/append   # 流式回复
POST {gateway}/api/v1/send                        # 一次性回复
POST {gateway}/api/v1/push                        # 主动推送
```

完整字段表、时序语义、错误码与重试建议：**[docs/对接指南.md](docs/对接指南.md)**（下游必读）。

## 协议行为知识库

企微智能机器人是较新的开放能力，公开文档之外有大量只有实测才知道的平台行为，我们整理在
**[docs/协议行为实录.md](docs/协议行为实录.md)**：

- stream 帧是「每拍全量替换」而非增量追加（空串 finish 会**清空用户气泡**）
- 智能机器人拒绝 text 型回复帧（errcode 40008）——send 路径的正确姿势
- 断线窗消息**不补推**，重连反而触发当日历史整体重推
- 回复凭据一次性语义、10 分钟回复硬限、20480 字节截断、errcode 实录表……

## 边界声明

- 投递语义为 **at-least-once**，exactly-once 由下游按 `msgId` 幂等实现（强制要求）
- 当前为**单企业多 bot** 模型（一个 corpId 下多个 botKey）；多租户 SaaS 场景不在支持范围
- 网关不承诺：下游 2xx 之后业务处理的可靠性、回复内容合规审核、业务级会话状态

## 构建

- JDK 21（虚拟线程）· Spring Boot 3.5.x · PostgreSQL 16（MyBatis + Flyway）· Redis（Sentinel + AOF）
- `mvn clean test`：全部单测不依赖中间件
- Docker：`Dockerfile`（eclipse-temurin:21-jre，fat jar）

## License

**双授权**：

- 开源使用：[AGPL-3.0](LICENSE) —— 自部署、修改、再分发自由；基于本网关对外提供 SaaS
  托管服务的，其修改部分须同样开源
- 商业授权：不想受 AGPL 约束（闭源集成、托管服务、定制支持）？
  见 [docs/COMMERCIAL-LICENSING.md](docs/COMMERCIAL-LICENSING.md)

## 作者

曹工，一名头发尚在的中登，写 Java 十三年，全花在一线。本项目从立项、协议实测到开源的全过程
踩坑实录在公众号 **「曹工的落地笔记」**（微信搜索同名）。没跑过的代码不推荐，没踩过的坑不瞎说。
