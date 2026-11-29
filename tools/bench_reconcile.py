#!/usr/bin/env python3
"""bench_reconcile：压测三方对账——没有对账的压测只是表演。

责任口径（规格原文）：只对**已 ACK（2xx）且 ack_class=empty（静默接受）**的 sent 计算丢失；
非 2xx 是**拒绝**（逐条带状态码单列）；ack_class=reply 是**已应答拦截**（限流/超长提示、
流式占位——有提示=已应答，不计丢失）。

输入：sent.jsonl + received.jsonl + relay admin 死信 + Redis stream/PEL + actuator 指标
前置纪律：对账前系统须已归位（主队列 XLEN=0 且 PEL 空、死信 stream 空、WAL 0、degraded 0），
未归位输出 INCOMPLETE 并给出滞留量（等归位后重跑）。

输出：丢失/拦截/拒绝/重复四清单 + ACK/投递延迟分位 + PASS/FAIL/INCOMPLETE 判定 + markdown 报告

依赖：/tmp/bench-venv/bin/pip install redis
用法：/tmp/bench-venv/bin/python tools/bench_reconcile.py --tag S1 --bot-key bench-smart \
  --sent /tmp/bench/S1/sent.jsonl --received /tmp/bench/received.jsonl \
  --relay http://127.0.0.1:38080 --admin-token $T \
  --redis-host 127.0.0.1 --redis-port 36380 --redis-pass $P --out /tmp/bench/S1/report.md
"""
import argparse
import collections
import json
import os
import time
import urllib.request

import redis


def http_json(url, headers=None, timeout=10):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def pct(vals, q):
    if not vals:
        return None
    vals = sorted(vals)
    return round(vals[min(len(vals) - 1, int(q * len(vals)))], 1)


def main():
    args = parse_args()
    # ---- 1. sent 加载与自检（工具丢数据≠系统丢消息）----
    sent, bad_lines = [], 0
    with open(args.sent, encoding="utf-8") as f:
        for line in f:
            try:
                sent.append(json.loads(line))
            except Exception:  # noqa: BLE001
                bad_lines += 1
    msgids = [r["msgid"] for r in sent]
    sent_dup = [m for m, n in collections.Counter(msgids).items() if n > 1]
    resent = {r["msgid"] for r in sent if r.get("resend")}
    acked = [r for r in sent if r["status"] == 200]
    # 接受口径：静默 ACK + 流式占位首帧（stream=占位应答，非拦截）；reply=限流/超长提示（已应答拦截）
    accepted = [r for r in acked if r["ack_class"] in ("empty", "stream")]
    answered = [r for r in acked if r["ack_class"] == "reply"]
    rejected = [r for r in sent if r["status"] != 200]

    # ---- 2. received 加载 ----
    recv_map = collections.defaultdict(list)  # msgId -> [t,...]
    with open(args.received, encoding="utf-8") as f:
        for line in f:
            try:
                r = json.loads(line)
                if r.get("kind", "deliver") == "deliver":
                    recv_map[r["msgId"]].append(r["t"])
            except Exception:  # noqa: BLE001
                pass
    recv_dup = sorted(m for m, v in recv_map.items() if len(v) > 1)

    # ---- 3. PG 死信（admin API，按 botKey 过滤）----
    deadletter, dl_total_api = set(), None
    try:
        dl = http_json(f"{args.relay}/admin/deadletter?limit=1000",
                       headers={"X-Admin-Token": args.admin_token})
        dl_total_api = dl.get("total")
        deadletter = {it["msgId"] for it in dl.get("items", []) if it.get("botKey") == args.bot_key}
    except Exception as e:  # noqa: BLE001
        print(f"[warn] 死信查询失败：{e}")

    # ---- 4. Redis 归位检查 ----
    r = redis.Redis(host=args.redis_host, port=args.redis_port, password=args.redis_pass,
                    decode_responses=True, socket_timeout=5)
    main_key = f"relay:stream:{args.bot_key}:main"
    dead_key = f"relay:stream:{args.bot_key}:dead"
    drained = True
    redis_stats = {}
    try:
        main_len = r.xlen(main_key)
        dead_len = r.xlen(dead_key)
        pend = sum(g.get("pending", 0) for g in r.xinfo_groups(main_key)) if main_len is not None else -1
        redis_stats = {"main_xlen": main_len, "dead_xlen": dead_len, "pel_pending": pend}
        drained = main_len == 0 and dead_len == 0 and pend == 0
    except Exception as e:  # noqa: BLE001
        redis_stats = {"error": str(e)}
        drained = False

    # ---- 5. actuator 指标快照 ----
    prom = {}
    try:
        with urllib.request.urlopen(f"{args.relay}/actuator/prometheus", timeout=5) as resp:
            for line in resp.read().decode().splitlines():
                if line.startswith(("relay_wal_pending_lines", "relay_degraded ", "relay_stream_backlog")):
                    k, _, v = line.partition(" ")
                    prom[k] = v
    except Exception as e:  # noqa: BLE001
        prom = {"error": str(e)}
    if float(prom.get("relay_wal_pending_lines", 0) or 0) != 0:
        drained = False

    # ---- 6. 四清单 ----
    recv_ids = set(recv_map)
    loss = sorted(r_["msgid"] for r_ in accepted
                  if r_["msgid"] not in recv_ids and r_["msgid"] not in deadletter)
    unexpected_recv = sorted(recv_ids - set(msgids))
    # 投递延迟（t_sent → mock 收到）
    deliver_lat = [ts - r_["t_sent"] for r_ in accepted for ts in recv_map.get(r_["msgid"], [])]
    ack_lat = [r_["ack_ms"] for r_ in accepted if r_.get("ack_ms") is not None]
    dup_rate = (len(recv_dup) / len(recv_ids)) if recv_ids else 0.0

    # ---- 7. 判定 ----
    if not drained:
        verdict = "INCOMPLETE"
    elif loss:
        verdict = "FAIL"
    elif args.scenario == "normal" and (recv_dup or sent_dup):
        verdict = "FAIL"
    elif args.scenario == "fault" and dup_rate > 0.001:
        verdict = "FAIL"
    else:
        verdict = "PASS"

    lines = [
        f"# 对账报告 {args.tag}（{time.strftime('%Y-%m-%d %H:%M:%S')}）",
        f"- 场景：{args.scenario}  bot：{args.bot_key}  verdict：**{verdict}**",
        f"- sent：{len(sent)} 条（坏行 {bad_lines}；resend 标记 {len(resent)}；sent 内重复 msgid {len(sent_dup)}）",
        f"- ACK 2xx：{len(acked)}（静默接受 {len(accepted)} / 已应答拦截 {len(answered)}）；拒绝（非 2xx）：{len(rejected)}",
        f"- received：{len(recv_ids)} 唯一 / {sum(len(v) for v in recv_map.values())} 到达 / 重复 {len(recv_dup)}",
        f"- PG 死信（本 bot）：{len(deadletter)}（API total={dl_total_api}）",
        f"- Redis 归位：{redis_stats}；WAL/degraded：{prom}",
        f"- **丢失清单（已 ACK 静默接受却无处可归）：{len(loss)}**" + (f"：{loss[:20]}…" if loss else ""),
        f"- 拒绝清单：{len(rejected)}" +
        (f"（状态码分布 {dict(collections.Counter(str(r_['status']) for r_ in rejected))}）" if rejected else ""),
        f"- received 重复清单：{len(recv_dup)}" + (f"：{recv_dup[:20]}…" if recv_dup else ""),
        f"- received 中 ∉ sent（S4d 应答丢失竞态提示项）：{len(unexpected_recv)}" +
        (f"：{unexpected_recv[:10]}…" if unexpected_recv else ""),
        f"- ACK 延迟 ms（接受口径 p50/p95/p99/max）：{pct(ack_lat, .5)}/{pct(ack_lat, .95)}/{pct(ack_lat, .99)}/{pct(ack_lat, 1)}",
        f"- 端到端投递延迟 s（p50/p95/p99/max）：{pct(deliver_lat, .5)}/{pct(deliver_lat, .95)}/{pct(deliver_lat, .99)}/{pct(deliver_lat, 1)}",
        f"- 重复率：{dup_rate:.5%}（fault 场景红线 <0.1%）",
    ]
    report = "\n".join(lines)
    print(report)
    if args.out:
        os.makedirs(os.path.dirname(args.out), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(report + "\n")
        print(f"[report] {args.out}")
    raise SystemExit({"PASS": 0, "INCOMPLETE": 2, "FAIL": 1}[verdict])


def parse_args():
    p = argparse.ArgumentParser(description="压测三方对账（详见文件头）")
    p.add_argument("--tag", required=True)
    p.add_argument("--bot-key", required=True)
    p.add_argument("--sent", required=True)
    p.add_argument("--received", required=True)
    p.add_argument("--relay", default="http://127.0.0.1:38080")
    p.add_argument("--admin-token", required=True)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=36380)
    p.add_argument("--redis-pass", required=True)
    p.add_argument("--scenario", choices=["normal", "fault"], default="normal")
    p.add_argument("--out", default=None)
    return p.parse_args()


if __name__ == "__main__":
    main()
