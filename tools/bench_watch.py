#!/usr/bin/env python3
"""bench_watch：压测耐力观测采样器（《压测方案.md》P4-S11 / S2）——内存泄漏判定主工具。

每分钟一行 JSONL（--out），采样五路：
  1. relay /actuator/prometheus：JVM 堆 used/committed、GC 次数与累计停顿、
     relay_wal_pending_lines / relay_degraded / relay_stream_backlog / relay_deliver_inflight
  2. Redis（redis-py）：used_memory、key 总数（INFO keyspace 合计——TTL 回落与键泄漏判定）
  3. 容器 RSS：ssh docker stats --no-stream relaygate-app（可选 --ssh-host 空=跳过）
  4. mock 收包：bench_agent /stats（速率与累计）
  5. 时间戳：epoch + 本地时刻（曲线横轴）

判读（报告用）：JVM 堆 used、Redis used_memory、key 数、RSS 四条曲线在恒定负载下**斜率≈0**（剔除
注乱窗）= 无泄漏；持续爬升=逐项归因（分片 map / 在途登记 / delivered·session·index 键 / ES 事件缓冲）。

用法：/tmp/bench-venv/bin/python tools/bench_watch.py --interval 60 --duration 28800 \
        --out /tmp/bench/S11/watch.jsonl
"""
import argparse
import json
import subprocess
import time
import urllib.request

import redis


def parse_prom(base: str) -> dict:
    out = {}
    try:
        with urllib.request.urlopen(f"{base}/actuator/prometheus", timeout=5) as resp:
            for line in resp.read().decode().splitlines():
                if line.startswith("#") or " " not in line:
                    continue
                k, v = line.rsplit(" ", 1)
                try:
                    out[k] = float(v)
                except ValueError:
                    pass
    except Exception as e:  # noqa: BLE001
        out["_prom_err"] = str(e)
    return out


def main():
    p = argparse.ArgumentParser(description="耐力观测采样器（详见文件头）")
    p.add_argument("--relay", default="http://127.0.0.1:38080")
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=36380)
    p.add_argument("--redis-pass", required=True)
    p.add_argument("--mock", default="http://127.0.0.1:9201")
    p.add_argument("--ssh-host", default="user@127.0.0.1",
                   help="空=跳过容器 RSS 采样")
    p.add_argument("--docker", default="/usr/local/bin/docker")
    p.add_argument("--interval", type=int, default=60)
    p.add_argument("--duration", type=int, default=28800)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    r = redis.Redis(host=args.redis_host, port=args.redis_port, password=args.redis_pass,
                    decode_responses=True, socket_timeout=5)
    end = time.time() + args.duration
    with open(args.out, "a", encoding="utf-8") as fh:
        while time.time() < end:
            row = {"t": time.time(), "local": time.strftime("%H:%M:%S")}
            # 1. relay / JVM
            prom = parse_prom(args.relay)
            row["jvm_heap_used"] = sum(v for k, v in prom.items()
                                        if k.startswith("jvm_memory_used_bytes")
                                        and 'area="heap"' in k) or None
            row["jvm_gc_pause_sum"] = sum(v for k, v in prom.items()
                                          if k.startswith("jvm_gc_pause_seconds_sum"))
            row["wal_pending"] = prom.get("relay_wal_pending_lines")
            row["degraded"] = prom.get("relay_degraded")
            row["backlog"] = max((v for k, v in prom.items()
                                  if k.startswith("relay_stream_backlog")), default=0.0)
            # 2. Redis
            try:
                info = r.info("memory")
                keyspace = r.info("keyspace")
                row["redis_mem"] = info.get("used_memory")
                row["redis_keys"] = sum(int(db.get("keys", 0)) for db in keyspace.values())
            except Exception as e:  # noqa: BLE001
                row["_redis_err"] = str(e)
            # 3. 容器 RSS
            if args.ssh_host:
                try:
                    # ssh_host=local：本机直调 docker（观测器与容器同机时不走 ssh）
                    if args.ssh_host == "local":
                        cmd = (f"{args.docker} stats --no-stream "
                               f"--format \"{{{{.MemUsage}}}}\" relaygate-app")
                    else:
                        cmd = (f"ssh {args.ssh_host} '{args.docker} stats --no-stream "
                               f"--format \"{{{{.MemUsage}}}}\" relaygate-app'")
                    mem = subprocess.run(cmd, shell=True, capture_output=True, text=True,
                                         timeout=20).stdout.strip().split("/")[0].strip()
                    row["rss"] = mem
                except Exception:  # noqa: BLE001
                    row["rss"] = None
            # 4. mock
            try:
                with urllib.request.urlopen(f"{args.mock}/stats", timeout=3) as resp:
                    st = json.loads(resp.read())
                row["mock_unique"] = st.get("unique")
                row["mock_r10s"] = st.get("rate_10s")
            except Exception:  # noqa: BLE001
                pass
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
            fh.flush()
            print(f"[watch] {row['local']} heap={row.get('jvm_heap_used')} "
                  f"gc={row.get('jvm_gc_pause_sum')} rss={row.get('rss')} "
                  f"redis={row.get('redis_mem')} keys={row.get('redis_keys')}", flush=True)
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
