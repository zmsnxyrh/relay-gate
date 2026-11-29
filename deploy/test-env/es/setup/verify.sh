#!/usr/bin/env bash
# 归档 ES 底座验证：IK 整词分词 / mapping / 别名 / ILM 到期删除加速模拟
# 用法：./verify.sh [--quick-ilm]   # --quick-ilm 跑秒级临时策略模拟 3 年到期删除（验证后清理）
set -euo pipefail
ES_URL="${ES_URL:-http://127.0.0.1:39200}"
PASS=0; FAIL=0
check() { if [ "$1" = "0" ]; then PASS=$((PASS+1)); echo "PASS  $2"; else FAIL=$((FAIL+1)); echo "FAIL  $2"; fi; }

echo "== IK 整词分词（自定义词库生效后「企业微信」不再切碎）"
tokens=$(curl -s "$ES_URL/conversation-write/_analyze" -H 'Content-Type: application/json' \
  -d '{"analyzer":"ik_smart","text":"企业微信智能机器人"}' | python3 -c \
  'import json,sys; print(" ".join(t["token"] for t in json.load(sys.stdin)["tokens"]))')
echo "   ik_smart 分词: $tokens"
case "$tokens" in
  *企业微信*) check 0 "「企业微信」整词保留（词库 relay-extra.txt 生效）";;
  *) check 1 "「企业微信」仍被切碎（检查 ik-dict 挂载与热更新）";;
esac

echo "== mapping 抽查（content=ik_max_word / ts=epoch_millis / keyword 维度）"
map=$(curl -s "$ES_URL/conversation-write/_mapping" | python3 -c \
  'import json,sys; m=list(json.load(sys.stdin).values())[0]["mappings"]["properties"]
print("OK" if m["content"]["analyzer"]=="ik_max_word" and m["ts"]["format"]=="epoch_millis"
and m["botKey"]["type"]=="keyword" else "BAD")')
check $([ "$map" = "OK" ] && echo 0 || echo 1) "mapping 与  一致"

echo "== 写入别名存在"
alias=$(curl -s "$ES_URL/_alias/conversation-write" | python3 -c \
  'import json,sys; print("OK" if json.load(sys.stdin) else "BAD")')
check $([ "$alias" = "OK" ] && echo 0 || echo 1) "conversation-write 别名就位"

echo "== 文档写入/检索回环（_id=eventId 幂等）"
id="verify-$(date +%s)"
curl -s -o /dev/null -X POST "$ES_URL/conversation-write/_doc/$id" -H 'Content-Type: application/json' \
  -d '{"direction":"in","content":"验证企业微信归档检索","ts":'$(date +%s000)',"capturedAt":'$(date +%s000)'}'
curl -s -o /dev/null -X POST "$ES_URL/conversation-write/_doc/$id" -H 'Content-Type: application/json' \
  -d '{"direction":"in","content":"验证企业微信归档检索","ts":'$(date +%s000)',"capturedAt":'$(date +%s000)'}'
curl -s -X POST "$ES_URL/conversation-write/_refresh" -o /dev/null
count=$(curl -s "$ES_URL/conversation-write/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
dup=$(curl -s "$ES_URL/conversation-write/_search?q=_id:$id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["hits"]["total"]["value"])')
check $([ "$dup" = "1" ] && echo 0 || echo 1) "同 _id 重写幂等（hits=${dup}）"
curl -s -o /dev/null -X DELETE "$ES_URL/conversation-write/_doc/$id"
echo "   （清理验证文档 count=${count}）"

if [ "${1:-}" = "--quick-ilm" ]; then
  echo "== ILM 加速模拟"
  curl -s -o /dev/null -X PUT "$ES_URL/_ilm/policy/relay-ilm-verify-quick" -H 'Content-Type: application/json' \
    -d '{"policy":{"phases":{"delete":{"min_age":"2s","actions":{"delete":{}}}}}}'
  curl -s -o /dev/null -X PUT "$ES_URL/relay-ilm-verify-idx" -H 'Content-Type: application/json' \
    -d '{"settings":{"index.lifecycle.name":"relay-ilm-verify-quick"}}'
  sleep 6
  gone=$(curl -s -o /dev/null -w "%{http_code}" "$ES_URL/relay-ilm-verify-idx")
  check $([ "$gone" = "404" ] && echo 0 || echo 1) "ILM min_age 到期索引被删除（HTTP ${gone}）"
  curl -s -o /dev/null -X DELETE "$ES_URL/_ilm/policy/relay-ilm-verify-quick"
  echo "   （临时策略已清理）"
fi

echo "结果：$PASS 通过 / $FAIL 失败"
exit $([ "$FAIL" = "0" ] && echo 0 || echo 1)
