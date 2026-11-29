# relay-gate 测试环境（专属 Docker 服务器）

> 项目约定口径：开发本机禁装中间件；本目录编排在**另一台专属服务器**上运行，即"远程测试实例"。
> v2.3 从交付物移除的是本机 docker-compose，本编排是服务器专属（用户 2026-11-17 授权场景）。

## 1. 准备

```bash
cd deploy/test-env
cat > .env <<'EOF'
PG_PASSWORD=<生成一个>
REDIS_PASSWORD=<生成一个>
EOF
chmod 600 .env        # .env 禁进 git（.gitignore 已含）
```

> **凭证档案**：服务器各中间件的地址/账号/密码统一记录在 `CREDENTIALS.local.md`
> （与本文件同目录，`*.local.md` 已 gitignore，本地维护，禁进 git）。

## 2. 最小集（基础 E2E）

```bash
docker compose up -d
docker compose ps     # 等 pg/redis 健康
```

本机 relay 侧 `application-local.yml` 对照（IP 换服务器地址）：

```yaml
spring:
  datasource:
    url: jdbc:postgresql://<服务器IP>:35432/relaygate
    username: relaygate_app
    password: ${RELAY_PG_PASSWORD}
  data:
    redis:
      host: <服务器IP>
      port: 36379
      password: ${RELAY_REDIS_PASSWORD}
```

启动后 Flyway 自动建表（bot_config / dead_letter），表空时按 yaml 种子自动播种。

## 3. 哨兵集（故障注入专项）

```bash
docker compose -f docker-compose.sentinel.yml up -d
```

relay 侧切 Sentinel 配置：

```yaml
spring:
  data:
    redis:
      sentinel:
        master: relay-main
        nodes: <服务器IP>:36381,<服务器IP>:36382,<服务器IP>:36383
      password: ${RELAY_REDIS_PASSWORD}
```

演练：
1. `run_e2e.py basic` 稳定流量 → `docker stop relaygate-redis-master`（严格 kill -9：`docker inspect -f '{{.State.Pid}}' relaygate-redis-master | xargs kill -9`）
2. 等哨兵提升新主（down-after 5s + failover 窗口）→ 观察 relay `relay_degraded` 与恢复
3. 断言：已 ACK 消息零丢失、不重不发（agent mock `/stats` 幂等计数核对）

注意：单实例 compose 与哨兵 compose 的 Redis 是两套独立数据，二选一起，勿同时指。

## 4. 观测栈（可选，验指标/审计时再上）

- **Prometheus + Grafana**：可再加容器抓 `http://<开发机IP>:8080/actuator/prometheus`
  （跨机可达即可；K8s 版 kube-prometheus-stack 属生产交付，服务器不必复刻）
- **Loki/Promtail**：promtail 必须与审计文件同机——审计文件在开发机 `./data/audit/`，
  所以 promtail 要么跑在开发机（二进制），要么 relay 也容器化跑服务器；服务器方案下挂载 relay 数据卷。
  基础功能验证不需要它（审计文件本身就是完整留痕）。

## 5. 集成测试复用（可选）

```bash
RELAY_IT_REDIS=1 RELAY_IT_REDIS_HOST=<服务器IP> RELAY_IT_REDIS_PORT=36379 \
RELAY_IT_REDIS_PASSWORD=... mvn test -Dtest='RedisRateLimiterIT'
```

## 端口占用一览

| 端口（宿主机） | 服务 |
|---|---|
| 35432 | PostgreSQL 16 |
| 36379 | Redis 单实例（最小集） |
| 36380/36381/36382/36383 | 哨兵集：主/哨兵1/2/3 |
| 38080 | relay 本体（全量集；开发机 mock 打这里） |
| 39090/39093 | Prometheus / Alertmanager |
| 33000 / 33100 | Grafana / Loki |
| 39000 / 39002 | SeaweedFS S3 API / master 状态页（Loki 对象存储，middleware 集） |
| 39200 / 39201 | Elasticsearch / Kibana（内容归档检索，v2.7） |

资源参考：最小集 <1GB 内存；哨兵集 ~2GB；AOF always 下磁盘写入较活跃，服务器留 10GB+。

---

## 6. 全量集（高配服务器，docker-compose.full.yml）

一栈打包：PG + Redis 哨兵六件套（AOF always/noeviction 对齐生产红线）+ **relay 本体** +
观测自建栈（Prometheus/Alertmanager/Grafana + Loki/Promtail + redis-exporter）。

**relay 容器化的两个原因**：① Promtail 必须与审计文件同机（同挂 /data 卷）；② 哨兵以
Docker 服务名通告主节点，relay 须在同网络内寻址——开发机直连哨兵集解析不到 `redis-master`。
（开发机上跑 relay 联调用最小集单实例即可。）

### 启动

```bash
# 开发机：打包并同步
mvn clean package -DskipTests
scp target/relay-gate-*.jar <服务器>:<仓库>/deploy/test-env/relay/app.jar

# 服务器：
cd deploy/test-env
cp .env.example .env && vim .env                    # 四个凭证
cp relay-config/application-seed.example.yml relay-config/application-seed.yml
vim relay-config/application-seed.yml               # agent-base-url 填开发机 IP（mock 在开发机跑）
mkdir -p relay
docker compose -f docker-compose.full.yml up -d
docker compose -f docker-compose.full.yml ps        # 14 个容器
```

### 验证入口

| 入口 | 地址 |
|---|---|
| relay | `http://<服务器IP>:38080`（健康 `:38080/actuator/health/readiness`，指标 `:38080/actuator/prometheus`） |
| Grafana | `http://<服务器IP>:33000`（数据源已置备：Prometheus + Loki 查审计 `{job="relay-audit"}`） |
| Prometheus | `http://<服务器IP>:39090`（告警页看 5 条规则） |
| admin | `curl -H "X-Admin-Token: $RELAY_ADMIN_TOKEN" http://<服务器IP>:38080/admin/deadletter` |

### E2E（开发机执行，指向服务器 relay）

```bash
python3 tools/mock_agent.py --port 9001 --api-key demo-agent-key \
    --relay-url http://<服务器IP>:38080 --auto-reply stream &
python3 tools/run_e2e.py all --relay http://<服务器IP>:38080 \
    --bot-key demo-smart --token demo-token \
    --aes-key 0000000000000000000000000000000000000000000 --api-key demo-agent-key
```

### 故障注入演练

```bash
# 哨兵切换：AOF always 下已 ACK 消息零丢失
docker exec relaygate-redis-master redis-cli -a $REDIS_PASSWORD XLEN relay:stream:demo-smart:main
docker stop relaygate-redis-master        # 温和停；严格 kill -9 用 docker inspect 拿 PID
# 等提升新主（down-after 5s）→ 观察 Grafana relay_degraded 抖动恢复 → 复查 XLEN 不丢

# PG 停机：消息收发不受影响（配置缓存/死信滞留 stream+告警）
docker stop relaygate-pg && docker start relaygate-pg

# Redis 全停：消息落 WAL 且 ACK 正常 → 恢复后重放投递不丢不重
docker stop relaygate-redis-master relaygate-redis-replica-1 relaygate-redis-replica-2
```

注意：最小集/哨兵集/全量集三个 compose 的数据卷相互独立，同一时间起一套即可。
