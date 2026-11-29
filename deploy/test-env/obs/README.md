# obs/ · 观测与存储栈配置文件地图（防遗忘）

> 本目录 = 服务器 `~/relay-gate-test/obs/` 的镜像，compose 挂载这些文件启动容器。
> **文件即真相**：改配置改这里的文件 → scp 到服务器 → 重建对应容器。UI 里临时改过的东西（Grafana 面板）下次文件更新会被覆盖——**改面板请改 JSON，不要在 UI 里改**。

| 文件 | 作用 | 挂载给 | 关键约定 |
|---|---|---|---|
| `prometheus.yml` | 抓取目标（relay:7777 + redis-exporter 多目标）与告警规则引用 | prometheus | relay 容器化前 relay target 显示 down 属预期 |
| `alert-rules.yml` | 6 条核心告警（积压/WAL/死信/degraded/哨兵/长连接切换风暴） | prometheus | 与 告警清单一一对应 |
| `alertmanager.yml` | 告警路由 | alertmanager | |
| `loki-config.yml` | Loki 单机配置（**对象存储 SeaweedFS**，30d 保留） | loki | 凭证经 `-config.expand-env` 展开 `${S3_*}`；**bucketnames 在 common.storage.s3 下**（3.x 坑） |
| `promtail-config.yml` | 采集 relay 审计 JSONL → Loki | promtail | K8s 形态将变 sidecar |
| `grafana-provisioning/datasources/datasources.yml` | 三数据源：relay-prom / relay-loki / **relay-es**（ES 归档） | grafana | uid 固定，dashboard JSON 按 uid 引用 |
| `grafana-provisioning/dashboards/dashboards.yml` | dashboard 自动加载声明 | grafana | 指向 /var/lib/grafana/dashboards |
| `grafana-dashboards/relay-overview.json` | **业务总览面板**（六区：红线/流量/队列/依赖/审计/归档+Kibana 跳转） | grafana | 改完先 `python3 -m json.tool` 校验再传（引号转义踩过坑） |
| `seaweed-s3.json.example` | SeaweedFS S3 网关 IAM 模板 | seaweed | **实际 s3.json 由 .env 密钥部署时生成，凭证禁进 git** |
| `../es/Dockerfile` | ES 8.17 + IK 本地构建 | 构建用 | IK 版本须与 ES 精确匹配；插件安装必须 `USER elasticsearch` |
| `../seaweed/Dockerfile` | SeaweedFS 4.54 本地构建 | 构建用 | 基底 redis:7-alpine（本地已有）；ENTRYPOINT 已是 weed，command 从子命令写起 |

## 改动流程（拿 Grafana 面板举例）

```
本目录改 JSON → json.tool 校验 → scp 到服务器对应路径 → docker restart relaygate-grafana → API 验证面板数
```

## 与生产的关系

生产用 kube-prometheus-stack（helm）+ 同款 dashboard JSON + 同款告警规则（deploy/prometheus-rule.yaml 是 CRD 版）——**本目录是口径源头，生产清单从这里派生**。
