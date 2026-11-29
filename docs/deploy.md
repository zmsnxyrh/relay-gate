# 部署指南

relay-gate 是弱状态服务（K8s StatefulSet ×N，每 Pod 独立 WAL/审计 PVC），依赖 PG（bot 配置 +
死信归档）、Redis（可靠队列）、ES（内容归档，可选）。

## 1. 本地/测试环境（docker compose）

`deploy/test-env/` 提供四套编排，按需选集：

| 编排 | 内容 |
|---|---|
| `docker-compose.yml` | 最小集：PG + Redis（哨兵栈）+ relay |
| `docker-compose.middleware.yml` | 中间件集（不含 relay：全量集去掉 PG/relay，可与其他业务并存） |
| `docker-compose.full.yml` | 全量集：+ ES(IK)/SeaweedFS + 可观测栈（Prometheus/Grafana/Loki/Kibana） |
| `docker-compose.sentinel.yml` | 哨兵专项（relay 进 compose 网络，验证故障切换） |

详细口径（端口对照、资源参考、CREDENTIALS 约定、E2E 跑法）：**[deploy/test-env/README.md](../deploy/test-env/README.md)**。

## 2. 构建

```bash
mvn clean package                # fat jar（单测不依赖中间件）
docker build -t relay-gate .     # Dockerfile：eclipse-temurin:21-jre
```

## 3. 配置

三份 profile：

| profile | 用途 | 凭证 |
|---|---|---|
| `local` | 本地开发（连 compose 实例，自动播种 3 个 demo bot） | `${ENV}` 注入，支持明文占位 |
| `dev` | K8s 集群内联调（Service 短名连中间件） | K8s Secret → 环境变量 |
| `prd` | 生产（StatefulSet ×3） | 仅环境变量，**文件禁明文** |

关键环境变量：

| 变量 | 用途 |
|---|---|
| `RELAY_MASTER_KEY` | 凭证 AES-GCM 主密钥（Base64 32 字节；生成：`openssl rand -base64 32`） |
| `RELAY_PG_USERNAME` / `RELAY_PG_PASSWORD` | 数据库凭证 |
| `RELAY_REDIS_PASSWORD` | Redis 数据节点口令（哨兵本身无口令） |
| `RELAY_ADMIN_TOKEN` | `/admin/*` 运维 token（未配置则 admin 端点整体拒绝，fail closed） |
| `RELAY_ES_URL` | 归档 ES 地址（集群内 `http://relay-es:9200`） |
| `RELAY_BOT_*` | 种子 yaml 中 per-bot 凭证占位 |

**凭证加密**：bot 配置中的 secret/token/aesKey 等以 `enc:v1:` 前缀的 AES-GCM 密文入库
（无前缀值视为明文直通，仅限本地联调）。密文生成与校验辅助：`tools/crypto_vectors.py`。

**种子 bot**：`relay.bots` yaml 数组（PG 表空时自动播种）；生产 bot 清单在 PG 配置表维护
（管理台 `/admin/*`），yaml 仅种子/兜底。

## 4. K8s 要点

- **StatefulSet**（非 Deployment）：每 Pod 独立 WAL/审计 PVC（20Gi 级），Pod 漂移数据随卷；
- **副本数**：dev 单副本即可，生产 ×3（长连接多实例自动抢主，同一 bot 单实例消费，天然容灾）；
- **Secret**：`kubectl create secret generic relay-gate-secrets --from-literal=RELAY_PG_USERNAME=... ...`；
- **可选 sidecar**：Promtail 采集审计 JSONL → Loki（Grafana「审计事件流」面板数据源），
  配置参考 `deploy/test-env/obs/promtail-config.yml`；
- ES 归档索引置备：`deploy/test-env/es/setup/setup.sh`（ILM + keyword 维度模板，replicas=0 起）。

## 5. 可观测

- 指标：`/actuator/prometheus`（队列深度/投递结果/死信/熔断状态/长连接 connected 等）
- 看板：`deploy/test-env/obs/grafana-dashboards/relay-overview.json`（Grafana 导入即用）
- 告警：`deploy/test-env/obs/alert-rules.yml`（5 条核心规则：队列积压/死信新增/降级中/长连接断开/ES 归档停滞）
- 审计事件流：Loki `{job="relay-audit"}`（逐帧出站审计 `ws_stream_frame` 可完整还原帧序列）
