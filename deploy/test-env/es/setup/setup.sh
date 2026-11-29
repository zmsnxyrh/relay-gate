#!/usr/bin/env bash
# 内容归档 ES 底座一键置备（幂等）
# 用法：ES_URL=http://127.0.0.1:39200 KIBANA_URL=http://127.0.0.1:39201 ./setup.sh
#       ES_S3_KEY/ES_S3_SECRET（SeaweedFS 桶凭据，见 CREDENTIALS.local.md——gitignored）
set -uo pipefail

ES_URL="${ES_URL:-http://127.0.0.1:39200}"
KIBANA_URL="${KIBANA_URL:-http://127.0.0.1:39201}"

es() { curl -s -o /dev/null -w "%{http_code}" -m 10 -H 'Content-Type: application/json' "$@" || true; }
es_body() { curl -s -m 10 -H 'Content-Type: application/json' "$@" || true; }

echo "== 1/5 ILM 策略 relay-archive-3y（hot 到 1095d delete）"
echo "   HTTP $(es -X PUT "$ES_URL/_ilm/policy/relay-archive-3y" -d '{"policy":{"phases":{"hot":{"min_age":"0ms","actions":{}},"delete":{"min_age":"1095d","actions":{"delete":{}}}}}}')"

echo "== 2/5 索引模板 conversation-template（IK 分词 + keyword 维度）"
echo "   HTTP $(es -X PUT "$ES_URL/_index_template/conversation-template" -d '{"index_patterns":["conversation-*"],"template":{"settings":{"index.number_of_replicas":0,"index.lifecycle.name":"relay-archive-3y","index.lifecycle.rollover_alias":"conversation-write"},"mappings":{"properties":{"eventId":{"type":"keyword"},"direction":{"type":"keyword"},"capturePoint":{"type":"keyword"},"channel":{"type":"keyword"},"botKey":{"type":"keyword"},"corpId":{"type":"keyword"},"botType":{"type":"keyword"},"chatId":{"type":"keyword"},"userId":{"type":"keyword"},"msgId":{"type":"keyword"},"messageId":{"type":"keyword"},"msgType":{"type":"keyword"},"outcome":{"type":"keyword"},"content":{"type":"text","analyzer":"ik_max_word","search_analyzer":"ik_smart","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"ts":{"type":"date","format":"epoch_millis"},"capturedAt":{"type":"date","format":"epoch_millis"},"payload":{"type":"object","enabled":false}}}}}')"

echo "== 3/5 当月索引 + 写入别名 conversation-write（幂等）"
MONTH=$(date +%Y.%m)
if es_body "$ES_URL/conversation-$MONTH" | grep -v '"error"' | grep -q '"conversation-'; then
  echo "   conversation-$MONTH 已存在（补挂别名）"
  echo "   HTTP $(es -X PUT "$ES_URL/conversation-$MONTH/_alias/conversation-write" -d '{"is_write_index":true}')"
else
  echo "   HTTP $(es -X PUT "$ES_URL/conversation-$MONTH" -d "{\"aliases\":{\"conversation-write\":{\"is_write_index\":true}}}")"
fi

echo "== 4/5 快照仓库 relay-snapshots（SeaweedFS S3）+ SLM 每日策略"
if [ -z "${ES_S3_KEY:-}" ] || [ -z "${ES_S3_SECRET:-}" ]; then
  echo "   跳过：未设 ES_S3_KEY/ES_S3_SECRET（凭据见 deploy/test-env/CREDENTIALS.local.md）"
else
  echo "   HTTP $(es -X PUT "$ES_URL/_snapshot/relay-snapshots" -d '{"type":"s3","settings":{"endpoint":"relaygate-seaweed:8333","protocol":"http","path_style_access":true,"bucket":"es-snapshots","access_key":"'"$ES_S3_KEY"'","secret_key":"'"$ES_S3_SECRET"'"}}')"
  echo "   HTTP $(es -X PUT "$ES_URL/_slm/policy/relay-es-daily-snapshot" -d '{"schedule":"0 30 2 * * ?","name":"<relay-snap-{now/d}>","repository":"relay-snapshots","config":{"indices":["conversation-*"],"include_global_state":false},"retention":{"expire_after":"30d","min_count":5,"max_count":50}}')"
fi

echo "== 5/5 Kibana 数据视图 conversation-*（时间字段 ts）"
created=$(curl -s -o /dev/null -w "%{http_code}" -m 10 -X POST "$KIBANA_URL/api/saved_objects/index-pattern/conversation-archive" -H 'Content-Type: application/json' -H 'kbn-xsrf: setup' -d '{"attributes":{"title":"conversation-*","timeFieldName":"ts"}}' || true)
if [ "$created" = "409" ]; then
  echo "   数据视图已存在（跳过）"
else
  echo "   数据视图创建 HTTP $created"
fi

echo "== 完成。验证：ES_URL=$ES_URL $0 目录下 ./verify.sh --quick-ilm"
