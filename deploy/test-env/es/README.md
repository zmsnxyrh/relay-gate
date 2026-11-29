# 内容归档 ES 底座（步骤 16 交付）

> 设计依据 /《内容归档实施方案.md》；`setup.sh` 幂等可重跑。

## 组件

| 组件 | 口径 |
|---|---|
| 索引 | 月度 `conversation-{yyyy.MM}` + 写入别名 `conversation-write`（滚动零停机） |
| 保留 | ILM `relay-archive-3y`：hot → 1095d delete（**3 年**，用户拍板） |
| 分词 | `content`：ik_max_word 写入 / ik_smart 检索 + keyword 子字段；自定义词库 `../ik-dict/relay-extra.txt`（挂载进容器 IK config 目录，热更新模式） |
| 时间 | `ts` / `capturedAt` 均 date epoch_millis（入站企微秒由 Recorder 换算） |
| 快照 | repository `relay-snapshots`（SeaweedFS S3 `es-snapshots` 桶，path-style）+ SLM 每日 02:30，保留 30d |
| 视图 | Kibana 数据视图 `conversation-*`（时间字段 ts）+ Grafana 4 归档面板（datasource uid `relay-es`，provisioning 已接） |

## 置备与验证（服务器）

```bash
cd deploy/test-env/es/setup
ES_S3_KEY=... ES_S3_SECRET=... ./setup.sh          # 置备（S3 凭据见 CREDENTIALS.local.md，gitignored）
./verify.sh --quick-ilm                            # 验证：IK 整词/mapping/别名/幂等 + ILM 加速模拟
```

- 宿主执行默认 `ES_URL=http://127.0.0.1:39200`；容器内 `ES_URL=http://relay-es:9200`
- IK 词库更新：改 `../ik-dict/relay-extra.txt` 后容器内触发热更新（ES `relay-es:8.17.0-ik` 已开热更新模式），或重启容器

## 生产化差异（README 主文档同步）

- ES 开启 xpack security + 账号（本链所有 URL 补认证）
- 归档访问审计（谁查过归档——Kibana 访问日志）与生产盘加密
- 副本数：测试单节点 `number_of_replicas: 0`，生产改 1
