#!/usr/bin/env python3
"""bench_agent：压测可编程 mock 下游。

与 mock_agent.py 的分工：mock_agent 面向 E2E 功能断言（内存清单/自动回复）；
本工具面向压测对账——收包落 received.jsonl（逐行 flush，工具崩溃不丢已收记录），
幂等重复单独计数，行为可编程（故障注入用信号文件）。

  POST /api/wecom/message   收 relay 投递（X-Api-Key 鉴权；msgId 幂等计数）
  POST /wecom-sink          收 relay 对 response_url 的最终回复（计 sink_hits）
  GET  /stats               实时：arrivals/unique/duplicates/1s/10s/60s 速率/sink_hits
  GET  /healthz             存活

行为参数：--delay-ms（慢消费）--max-rps（确定性限速消费）--fail-rate（错误率）
         --hang（挂起不响应，触发 relay 10s 超时）--stop-file（存在即全 503，删恢复）

依赖：/tmp/bench-venv/bin/pip install aiohttp
用法：/tmp/bench-venv/bin/python tools/bench_agent.py --port 9201 --api-key bench-agent-key \
        --received /tmp/bench/received.jsonl
"""
import argparse
import asyncio
import collections
import json
import os
import random
import time

from aiohttp import web


class State:
    def __init__(self, args):
        self.args = args
        self.unique = set()
        self.duplicates = 0
        self.arrivals = collections.deque()  # (ts, msgId)
        self.sink_hits = 0
        self.first_ts = None
        self.last_ts = None
        self.fh = open(args.received, "a", encoding="utf-8")
        # --max-rps 确定性限速：令牌桶（容量=1s 配额，欠令牌即等待）
        self.bucket_tokens = float(args.max_rps) if args.max_rps else None
        self.bucket_last = time.monotonic()

    async def acquire(self):
        if not self.args.max_rps:
            return
        while True:
            now = time.monotonic()
            self.bucket_tokens = min(self.args.max_rps,
                                     self.bucket_tokens + (now - self.bucket_last) * self.args.max_rps)
            self.bucket_last = now
            if self.bucket_tokens >= 1:
                self.bucket_tokens -= 1
                return
            await asyncio.sleep(0.005)

    def record(self, msgid: str, dup: bool, kind: str = "deliver"):
        now = time.time()
        self.arrivals.append((now, msgid))
        if self.first_ts is None:
            self.first_ts = now
        self.last_ts = now
        self.fh.write(json.dumps({"msgId": msgid, "t": now, "dup": dup, "kind": kind}) + "\n")
        self.fh.flush()


def make_app(args, state: State) -> web.Application:
    async def deliver(request: web.Request) -> web.Response:
        if request.headers.get("X-Api-Key", "") != args.api_key:
            return web.json_response({"error": "bad api key"}, status=401)
        if args.stop_file and os.path.exists(args.stop_file):
            return web.json_response({"error": "stopped"}, status=503)
        if args.hang:
            await asyncio.sleep(3600)
        try:
            message = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"error": "bad json"}, status=400)
        await state.acquire()
        if args.delay_ms:
            await asyncio.sleep(args.delay_ms / 1000)
        if args.fail_rate and random.random() < args.fail_rate:
            return web.json_response({"error": "mock fail"}, status=500)
        msgid = str(message.get("msgId", ""))
        dup = msgid in state.unique
        if dup:
            state.duplicates += 1
        else:
            state.unique.add(msgid)
        state.record(msgid, dup)
        return web.json_response({"ok": True, "duplicate": dup})

    async def sink(request: web.Request) -> web.Response:
        state.sink_hits += 1
        body = {}
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            pass
        state.record(str(body.get("msgid", "")) or f"sink-{state.sink_hits}", False, kind="sink")
        return web.json_response({})

    async def stats(request: web.Request) -> web.Response:
        now = time.time()
        rate = lambda w: sum(1 for ts, _ in state.arrivals if ts > now - w)  # noqa: E731
        return web.json_response({
            "arrivals": len(state.arrivals), "unique": len(state.unique),
            "duplicates": state.duplicates, "sink_hits": state.sink_hits,
            "rate_1s": rate(1), "rate_10s": rate(10), "rate_60s": rate(60),
            "first_ts": state.first_ts, "last_ts": state.last_ts,
            "stopped": bool(args.stop_file and os.path.exists(args.stop_file)),
        })

    async def healthz(request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_post("/api/wecom/message", deliver)
    app.router.add_post("/wecom-sink", sink)
    app.router.add_get("/stats", stats)
    app.router.add_get("/healthz", healthz)
    return app


async def stats_logger(state: State):
    """每 10s 一行收包速率（nohup 日志可回溯消费曲线）"""
    while True:
        await asyncio.sleep(10)
        now = time.time()
        r10 = sum(1 for ts, _ in state.arrivals if ts > now - 10)
        print(f"[stats] unique={len(state.unique)} dup={state.duplicates} "
              f"rate_10s={r10 / 10:.1f}/s sink={state.sink_hits}", flush=True)


def main():
    p = argparse.ArgumentParser(description="压测可编程 mock 下游（详见文件头）")
    p.add_argument("--port", type=int, default=9201)
    p.add_argument("--api-key", required=True)
    p.add_argument("--received", default="/tmp/bench/received.jsonl")
    p.add_argument("--delay-ms", type=int, default=0)
    p.add_argument("--max-rps", type=int, default=0, help=">0 时确定性限速消费（S3 造积压）")
    p.add_argument("--fail-rate", type=float, default=0.0)
    p.add_argument("--hang", action="store_true", help="挂起不响应（触发 relay 投递超时）")
    p.add_argument("--stop-file", default="/tmp/wb-stop", help="存在即全 503（S4c 下游全停）")
    args = p.parse_args()
    os.makedirs(os.path.dirname(args.received), exist_ok=True)
    state = State(args)

    async def runner():
        app = make_app(args, state)
        asyncio.create_task(stats_logger(state))
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", args.port)
        await site.start()
        print(f"[bench_agent] listening 0.0.0.0:{args.port} received={args.received}", flush=True)
        while True:
            await asyncio.sleep(3600)

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
