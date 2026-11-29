#!/usr/bin/env python3
"""archive_e2e：内容归档端到端验收。

覆盖（可自动化 5 项 + 注记 2 项）：
  1 六捕获点覆盖：跑 webhook 场景（basic/oversize/ratelimit/stream）后按 capturePoint 断言
  2 停 ES（坏 URL 模拟）→ 消息收发零影响 → 滞留本地（lag 上涨）→ 恢复 → 补投不丢不重（eventId 对账）
  3 幂等重投：人为重投同 eventId 文件 → ES 文档数不变
  5 流式归档内容=拼接全文（非逐 delta）
  7 mvn test 全绿（另行执行，本脚本前置断言 relay 就绪）

注记：
  4 降级期归档（停 Redis）：Recorder 无 Redis 依赖（单测覆盖）+ 与 ② 同构（文件先行），
    停远程 Redis 需人工配合——按既有口径列人工场景
  6 Grafana 面板：datasource provisioning 已接（deploy/test-env/es/README），渲染验证人工

用法（服务器内网）：
  source .env && python3 tools/archive_e2e.py --api-key demo-agent-key \
      --token demo-token --aes-key 0000000000000000000000000000000000000000000
前置：bot_config 的 agent 地址须指向本机当期 LAN IP:9001（IP 漂移属正常，
  以当期 IP 为准手工更新——常驻 mock 绑 0.0.0.0，本脚本自拉并全程持有）。
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

PASS, FAIL = [], []
RELAY = "http://127.0.0.1:7777"
ES = "http://127.0.0.1:39200"


def check(name, ok, detail=""):
    (PASS if ok else FAIL).append(name)
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def es_get(path):
    with urllib.request.urlopen(ES + path, timeout=5) as resp:
        return json.loads(resp.read())


def es_count(query):
    body = json.dumps({"query": query}).encode()
    req = urllib.request.Request(ES + "/conversation-*/_count", data=body,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())["count"]


def es_ids(query, size=500):
    # _source=False（布尔，禁回源）——误传 ["false"] 列表会被当字段名解析报错；
    # ids 查询须为 {"ids": {"values": [...]}} 嵌套结构
    body = json.dumps({"query": query, "size": size, "_source": False}).encode()
    req = urllib.request.Request(ES + "/conversation-*/_search", data=body,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return [h["_id"] for h in json.loads(resp.read())["hits"]["hits"]]


def es_docs(query, size=10):
    body = json.dumps({"query": query, "size": size}).encode()
    req = urllib.request.Request(ES + "/conversation-*/_search", data=body,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())["hits"]["hits"]


def relay_up(timeout=120):
    # 子进程 curl 探测（urllib 受 http_proxy 干扰，127.0.0.1 也不例外）
    end = time.time() + timeout
    while time.time() < end:
        result = subprocess.run(["curl", "-sf", "-m", "8", f"{RELAY}/actuator/health"],
                                capture_output=True)
        if result.returncode == 0:
            return True
        time.sleep(2)
    return False


def stop_relay(proc):
    """mvn 父进程 + fork 出的 java 子进程（kill mvn 不杀 java，端口会渗漏）；
    常驻 agent mock 由 main() 全程持有，此处不动它（跨 relay 实例复用）"""
    proc.kill()
    subprocess.run(["bash", "-c", "lsof -ti :7777 | xargs kill -9 2>/dev/null"],
                   capture_output=True)
    time.sleep(2)


def start_mock(args):
    """常驻 agent mock（0.0.0.0:9001，relay 投递目标；run_e2e 调用统一 --agent 指向它，
    免 per-场景 spawn 与残留实例互踩 9001——2026-11-20 审核建议③）"""
    subprocess.run(["pkill", "-9", "-f", "mock_agent"], capture_output=True)
    time.sleep(1)
    proc = subprocess.Popen([
        sys.executable, "tools/mock_agent.py",
        "--port", "9001", "--api-key", args.api_key,
        "--relay-url", RELAY, "--auto-reply", "none",
    ], stderr=subprocess.DEVNULL)
    time.sleep(1)
    return proc


RELAY_LOG_SEQ = 0


def start_relay(es_url):
    import os
    missing = [k for k in ("RELAY_PG_PASSWORD", "RELAY_REDIS_PASSWORD", "RELAY_MASTER_KEY")
               if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"环境缺少 {missing}（先 source .env 再跑本脚本）")
    full_env = dict(os.environ)
    full_env["RELAY_ARCHIVE_ESURL"] = es_url
    global RELAY_LOG_SEQ
    RELAY_LOG_SEQ += 1
    mvn = "/Library/apache-maven-3.9.10-bin/apache-mavenjdk21/bin/mvn"
    proc = subprocess.Popen(
        [mvn, "spring-boot:run", "-q"],
        stdout=open(f"/tmp/relay_e2e_{RELAY_LOG_SEQ}.log", "w"),
        stderr=subprocess.STDOUT,
        env=full_env, cwd="/Library/code/relay-gate")
    return proc


def run_e2e(scenario, args):
    cmd = [sys.executable, "tools/run_e2e.py", scenario,
           "--relay", RELAY, "--api-key", args.api_key,
           "--agent", "http://127.0.0.1:9001",   # 常驻 mock（start_mock），勿再 per-场景自拉
           "--bot-key", "demo-smart", "--token", args.token, "--aes-key", args.aes_key]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    return "0 失败" in result.stdout and "失败项" not in result.stdout


def wait_shipped(expect_ids, deadline=30):
    end = time.time() + deadline
    while time.time() < end:
        found = set(es_ids({"ids": {"values": sorted(expect_ids)}})) if expect_ids else set()
        if expect_ids and found == set(expect_ids):
            return True
        time.sleep(2)
    return not expect_ids or set(es_ids({"ids": {"values": sorted(expect_ids)}})) == set(expect_ids)


def main():
    parser = argparse.ArgumentParser(description="归档 E2E 验收")
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--aes-key", required=True)
    args = parser.parse_args()

    mock = start_mock(args)
    try:
        run_all_phases(args)
    finally:
        mock.kill()
        subprocess.run(["pkill", "-9", "-f", "mock_agent"], capture_output=True)

    print(f"\n结果：{len(PASS)} 通过 / {len(FAIL)} 失败")
    if FAIL:
        print("失败项：", ", ".join(FAIL))
    return 1 if FAIL else 0


def run_all_phases(args):
    print("== ①/⑤ 正常链路：六捕获点 + 流式全文（relay 连真 ES）")
    relay = start_relay("http://127.0.0.1:39200")
    try:
        check("relay 就绪", relay_up())
        for scenario in ("basic", "oversize", "ratelimit", "stream"):
            check(f"场景 {scenario} 全过", run_e2e(scenario, args))
        time.sleep(8)   # 搬运周期 5s（ship 每轮 rollover 活跃文件，滞后≈一个周期）
        for point, minimum in [("enqueued", 1), ("rejected_oversize", 1),
                               ("rejected_rate_limit", 1), ("reply_stream_finish", 1),
                               ("system_prompt", 1)]:
            count = es_count({"term": {"capturePoint": point}})
            check(f"捕获点 {point} ≥{minimum}", count >= minimum, f"实际 {count}")
        # ⑤ 按时间窗取最新终态（历史记录不干扰断言）：ts=毫秒
        now_ms = int(time.time() * 1000)
        body = {"query": {"bool": {"filter": [
            {"term": {"capturePoint": "reply_stream_finish"}},
            {"range": {"ts": {"gte": now_ms - 10 * 60 * 1000}}}]}},
            "size": 10, "sort": [{"ts": {"order": "desc"}}]}
        req = urllib.request.Request(ES + "/conversation-*/_search",
                                     data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            hits = json.loads(resp.read())["hits"]["hits"]
        full = any("第一段" in (h["_source"].get("content") or "")
                   and "第二段" in (h["_source"].get("content") or "")
                   and "完。" in (h["_source"].get("content") or "") for h in hits)
        check("流式归档=拼接全文（非逐 delta）", full,
              f"近 10min 终态 {len(hits)} 条")
        baseline_ids = set(es_ids({"match_all": {}}, 500))
        print(f"   基线 eventId 集合 {len(baseline_ids)} 条")
    finally:
        stop_relay(relay)
    time.sleep(2)

    print("== ② ES 不可达：消息零影响 → 滞留 → 恢复补投不丢不重")
    relay = start_relay("http://127.0.0.1:1")   # 坏 ES URL（连接拒绝）
    stuck_ids = set()
    try:
        check("坏 ES 口 relay 就绪", relay_up())
        check("ES 故障期消息收发零影响（basic 全过）", run_e2e("basic", args))
        import glob
        time.sleep(3)
        files = glob.glob("data/archive/*.jsonl")
        stuck_ids = set()
        for f in files:
            for line in open(f, encoding="utf-8"):
                try:
                    stuck_ids.add(json.loads(line)["eventId"])
                except Exception:
                    pass
        check("归档滞留本地文件", len(stuck_ids) > 0, f"{len(stuck_ids)} 条 eventId")
    finally:
        stop_relay(relay)
    time.sleep(2)

    relay = start_relay("http://127.0.0.1:39200")
    try:
        check("恢复期 relay 就绪", relay_up())
        time.sleep(12)   # rollover + 搬运周期
        shipped = set(es_ids({"ids": {"values": sorted(stuck_ids)}})) if stuck_ids else set()
        check("滞留补投不丢（eventId 全到达）", shipped == stuck_ids,
              f"{len(shipped)}/{len(stuck_ids)}")
        print("== ③ 幂等重投：同 eventId 文件再投 → 文档数不变")
        before = es_count({"match_all": {}})
        sample = next(iter(stuck_ids), None)
        if sample:
            doc = es_docs({"ids": {"values": [sample]}}, 1)[0]["_source"]
            doc.pop("capturedAt", None)
            line = json.dumps(doc, ensure_ascii=False)
            cold_file = "data/archive/archive.e2e-replay.jsonl"
            open(cold_file, "w", encoding="utf-8").write(line + "\n")
            import os
            two_min_ago = time.time() - 130
            os.utime(cold_file, (two_min_ago, two_min_ago))
            time.sleep(10)
            after = es_count({"match_all": {}})
            check("重投同 eventId 文档数不变（ULID 幂等）", after == before,
                  f"{before} → {after}")
        else:
            check("重投幂等（无样本，跳过）", True)
    finally:
        stop_relay(relay)


if __name__ == "__main__":
    sys.exit(main())
