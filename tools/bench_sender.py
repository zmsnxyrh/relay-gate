#!/usr/bin/env python3
"""bench_sender：压测负载发生器。

与 mock_wecom.py 的分工：mock_wecom 是单发联调工具（AES 经 openssl 子进程，~10ms/条）；
本工具面向 50~500+ QPS 持续负载，AES 改 pycryptodome 进程内计算（~30µs/条）。密文体
发送前现生成现发——天然满足防重放 ±5min 窗口，等效于规格中「预生成池 + >4min 作废重签」
且无池饥饿问题（规格成稿时按 openssl 子进程成本设计，进程内计算后无需池化）。

依赖（独立 venv，不污染系统）：python3 -m venv /tmp/bench-venv &&
  /tmp/bench-venv/bin/pip install aiohttp pycryptodome

记录（--out-dir 下）：
  sent.jsonl   每条 {msgid, level, t_sent, t_ack, ack_ms, status, ack_class, reply, streaming, resend}
               ack_class：empty=静默接受（或去重静默拦截）/ reply=同步应答（限流提示/超长提示/流式占位）
               / opaque=200 但应答解密失败 / http_NNN=非 200 拒绝 / exc:*=连接层异常
  summary.json 每级汇总（目标 QPS/发送/成功/失败/状态码分布/ACK 分类/延迟分位
               + fd_start/fd_count=级初/级末进程 fd 快照，P4 ④ 泄漏审计；每级落盘，
               进程被 SIGKILL 也留已完成级别的 summary 与 fd 证据——④遗留2 定速单级同口径）
  每秒一行实时汇总（含 fd）打到 stdout（nohup 日志可回溯）

用法（阶梯）：/tmp/bench-venv/bin/python tools/bench_sender.py \
  --base-url http://127.0.0.1:38080 --bot-key bench-smart \
  --token bench-token --aes-key 000...0(43位) \
  --levels 50,100,200,300,500 --level-seconds 600 --cooldown 120 --out-dir /tmp/bench/S1
用法（定速）：--qps 350 --duration 3600
"""
import argparse
import asyncio
import base64
import collections
import hashlib
import json
import os
import signal
import random
import sys
import time
import uuid

import aiohttp
from Crypto.Cipher import AES

BLOCK = 32  # 企微 PKCS7 块 32（非标准 16）


def derive_key(encoding_aes_key: str) -> bytes:
    if len(encoding_aes_key) != 43:
        raise ValueError(f"EncodingAESKey 必须为 43 位，实际 {len(encoding_aes_key)}")
    key = base64.b64decode(encoding_aes_key + "=")
    if len(key) != 32:
        raise ValueError("EncodingAESKey 解码后必须 32 字节")
    return key


def pkcs7_pad(data: bytes, block: int = BLOCK) -> bytes:
    amount = block - (len(data) % block)
    return data + bytes([amount] * amount)


def pkcs7_unpad(data: bytes, block: int = BLOCK) -> bytes:
    amount = data[-1]
    if not 1 <= amount <= block or data[-amount:] != bytes([amount] * amount):
        raise ValueError("PKCS7 填充非法")
    return data[:-amount]


def sha1_sorted(*parts) -> str:
    """企微签名：参与方字典序升序拼接后 SHA1"""
    return hashlib.sha1("".join(sorted(parts)).encode()).hexdigest()


class WxCrypto:
    """进程内 AES-256-CBC（与 wx_crypto.py/Java 侧算法交叉一致；receiveid=智能机器人空串）"""

    def __init__(self, token: str, aes_key: str):
        self.token = token
        self.key = derive_key(aes_key)
        self.iv = self.key[:16]

    def encrypt(self, plain: str) -> str:
        msg = plain.encode()
        framed = os.urandom(16) + len(msg).to_bytes(4, "big") + msg  # + receiveid("")
        cipher = AES.new(self.key, AES.MODE_CBC, self.iv)
        return base64.b64encode(cipher.encrypt(pkcs7_pad(framed))).decode()

    def decrypt(self, b64: str) -> str:
        cipher = AES.new(self.key, AES.MODE_CBC, self.iv)
        framed = pkcs7_unpad(cipher.decrypt(base64.b64decode(b64)))
        msg_len = int.from_bytes(framed[20:24], "big")
        return framed[24:24 + msg_len].decode()


class Bench:
    def __init__(self, args):
        self.args = args
        self.crypto = WxCrypto(args.token, args.aes_key)
        self.run_id = uuid.uuid4().hex[:6]
        self.seq = 0
        self.recent = collections.deque(maxlen=4096)  # 近期 msgid（resend 场景复用，等效 0~5s 重试窗）
        self.fh = open(os.path.join(args.out_dir, "sent.jsonl"), "a", encoding="utf-8")
        self.counters = collections.defaultdict(int)  # 每秒窗口计数（monitor 用）
        self.lat_1s = collections.deque()             # 近 1s ack_ms
        # 优雅停发
        self.stopping = asyncio.Event()

    def build_plain(self, msgid: str) -> tuple[str, bool]:
        a = self.args
        content = f"BENCH{a.tag or 'X'} " + "x" * max(0, a.msg_bytes - 8)
        payload = {
            "msgid": msgid,
            "msgtype": "text",
            "from": {"userid": f"u{random.randrange(a.user_pool)}"},
            "create_time": int(time.time()),
            "text": {"content": content},
            "chatid": f"{a.chat_prefix}_{random.randrange(a.chat_pool)}",
        }
        streaming = a.stream_ratio > 0 and random.random() < a.stream_ratio
        if streaming:
            payload["response_url"] = a.response_sink
        return json.dumps(payload, ensure_ascii=False), streaming

    async def send_one(self, session: aiohttp.ClientSession, level: str):
        a = self.args
        self.seq += 1
        resend = a.resend_ratio > 0 and self.recent and random.random() < a.resend_ratio
        msgid = f"BENCH-{a.tag or 'S'}-{self.run_id}-{self.seq}" if not resend else random.choice(self.recent)
        plain, streaming = self.build_plain(msgid)
        enc = self.crypto.encrypt(plain)
        ts = str(int(time.time()))
        nonce = uuid.uuid4().hex[:16]
        sig = sha1_sorted(a.token, ts, nonce, enc)
        url = (f"{a.base_url}/callback/{a.bot_key}"
               f"?msg_signature={sig}&timestamp={ts}&nonce={nonce}")
        body = json.dumps({"encrypt": enc, "msgsignature": sig})
        rec = {"msgid": msgid, "level": level, "streaming": streaming, "resend": resend,
               "t_sent": time.time(), "status": 0, "ack_ms": None, "ack_class": "", "reply": ""}
        t0 = time.perf_counter()
        try:
            async with session.post(url, data=body, headers={"Content-Type": "application/json"}) as resp:
                text = await resp.text()
                rec["status"] = resp.status
                rec["t_ack"] = time.time()
                rec["ack_ms"] = round((time.perf_counter() - t0) * 1000, 2)
                if resp.status == 200 and text.strip():
                    try:
                        envelope = json.loads(text)
                        rec["reply"] = self.crypto.decrypt(envelope["encrypt"])[:120]
                        # 流式消息的同步应答=占位首帧（S1 断言项），与限流/超长提示分开口径
                        rec["ack_class"] = "stream" if streaming else "reply"
                    except Exception:  # noqa: BLE001
                        rec["ack_class"] = "opaque"
                        rec["reply"] = text[:80]
                else:
                    rec["ack_class"] = "empty" if resp.status == 200 else f"http_{resp.status}"
        except Exception as e:  # noqa: BLE001
            rec["t_ack"] = time.time()
            rec["ack_ms"] = round((time.perf_counter() - t0) * 1000, 2)
            rec["ack_class"] = f"exc:{type(e).__name__}"
        self.fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self.counters[(level, "sent")] += 1
        if rec["status"] == 200:
            self.counters[(level, "ok")] += 1
        else:
            self.counters[(level, "fail")] += 1
        if rec["ack_ms"] is not None:
            self.lat_1s.append((rec["t_ack"], rec["ack_ms"]))
        if not resend:
            self.recent.append(msgid)
        return rec

    async def run_level(self, session, name: str, qps: float, seconds: float):
        interval = 1.0 / qps
        loop = asyncio.get_running_loop()
        start = loop.time()
        next_t = start
        end = start + seconds
        tasks = set()
        launched = 0
        while True:
            if self.stopping.is_set():   # SIGTERM/SIGINT：停发（在途照常等待落账）
                break
            now = loop.time()
            if now >= end:
                break
            if next_t > now:
                await asyncio.sleep(min(next_t - now, 0.25))
                continue
            if next_t < now - 1.0:  # 积欠超 1s 不追发（避免补发风暴污染数据）
                next_t = now
            t = asyncio.create_task(self.send_one(session, name))
            tasks.add(t)
            t.add_done_callback(tasks.discard)   # P4 ④：完成即移除——整级百万级 task 强引用累积（泄漏候选②）
            launched += 1
            next_t += interval
        if tasks:
            done, pending = await asyncio.wait(tasks, timeout=60)
            for t in pending:  # 超时未归的按失败记录（连接挂着）
                t.cancel()
            # P4 ④：cancel 后必须 await——被取消 task 的 aiohttp 清理（连接归还/关闭）只有事件循环
            # 继续调度它才执行；不 await 即弃，连接清理悬空（泄漏候选①）
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        self.fh.flush()
        return launched


def dump_summary(summary: dict, args):
    """summary.json 落盘（每级后+收尾各一次）：进程被 SIGKILL（编排器 wait_procs 兜底杀）
    也留已完成级别的汇总与 fd 证据——④遗留2「定速模式 fd_count 恒 null」的根子在此：
    定速=单级，原实现只在全部级别结束后写一次，中途被杀即整份丢失。"""
    with open(os.path.join(args.out_dir, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)


def pct(sorted_vals, q):
    if not sorted_vals:
        return None
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def fd_count():
    """进程当前 fd 数（P4 ④ 审计）：Linux 读 /proc/self/fd，macOS 回退 /dev/fd（devfs，与 /proc 同口径：
    同样多计 listdir 自身 1 个 fd，两平台数值可直接互比）；两者皆无（如 Windows）返回 None。
    回退不用 lsof/psutil：lsof 每次约 15ms 的同步子进程会卡事件循环（monitor 每秒调一次，扰动发压
    节拍）且须剔除 cwd/txt 行；psutil 非 venv 依赖。/dev/fd 实测 0.01ms 量级（1500 fd 时 0.1ms），
    计数与 lsof 一致。每级结束打印一行——若 fd 随级别单调增长，即为泄漏实锤（下次复现直接指认源）"""
    for fd_dir in ("/proc/self/fd", "/dev/fd"):
        try:
            return len(os.listdir(fd_dir))
        except OSError:
            continue
    return None


async def monitor(bench: Bench, stop: asyncio.Event):
    """每秒一行实时汇总（stdout）"""
    last_sent = 0
    while not stop.is_set():
        await asyncio.sleep(1.0)
        sent = sum(v for (lvl, k), v in bench.counters.items() if k == "sent")
        ok = sum(v for (lvl, k), v in bench.counters.items() if k == "ok")
        now = time.time()
        while bench.lat_1s and bench.lat_1s[0][0] < now - 1:
            bench.lat_1s.popleft()
        lats = sorted(x for _, x in bench.lat_1s)
        print(f"[1s] send={sent - last_sent} total_sent={sent} total_fail={sent - ok} "
              f"p99_1s={pct(lats, 0.99)} fd={fd_count()}", flush=True)
        last_sent = sent


async def main_async():
    args = parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    bench = Bench(args)
    connector = aiohttp.TCPConnector(limit=args.conns, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=args.timeout)
    levels = ([("fixed", args.qps, args.duration)] if args.qps
              else [(f"L{q}", float(q), float(args.level_seconds)) for q in args.levels.split(",")])
    summary = {"tag": args.tag, "run_id": bench.run_id, "bot_key": args.bot_key,
               "base_url": args.base_url, "levels": []}
    stop = asyncio.Event()
    mon = asyncio.create_task(monitor(bench, stop))
    # SIGTERM/SIGINT 优雅收尾：停发 → 等在途（run_level 内 ≤60s）→ flush 落账 → 写 summary
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, bench.stopping.set)
        except NotImplementedError:   # 非 *nix 无信号句柄，退回默认行为
            pass
    started = time.time()
    interrupted = False
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        for i, (name, qps, seconds) in enumerate(levels):
            print(f"=== level {name} qps={qps:g} duration={seconds:g}s 开始 {time.strftime('%H:%M:%S')} ===", flush=True)
            fd_start = fd_count()   # ④遗留2：级初快照，与级末 fd_count 成对看级内趋势
            t0 = time.time()
            launched = await bench.run_level(session, name, qps, seconds)
            wall = time.time() - t0
            lvl = level_summary(bench, name, qps, launched, wall)
            if bench.stopping.is_set():
                lvl["stopped_early"] = True
                interrupted = True
            # P4 ④：级初/级末 fd 快照（单调增长=泄漏实锤）；定速单级与阶梯每级同口径填充
            lvl["fd_start"] = fd_start
            lvl["fd_count"] = fd_count()
            summary["levels"].append(lvl)
            print(json.dumps(summary["levels"][-1], ensure_ascii=False), flush=True)
            dump_summary(summary, args)   # 级级落盘：定速单级被编排器 kill 也留 summary 与 fd 证据
            if interrupted:
                print("=== 收到停止信号，跳过后续级别，等在途收尾 ===", flush=True)
                break
            # 冷却：等在途归零 + 级间间隔（最后一级不冷却）
            if i < len(levels) - 1 and args.cooldown > 0:
                print(f"=== level {name} 完成，冷却 {args.cooldown}s ===", flush=True)
                await asyncio.sleep(args.cooldown)
    stop.set()
    mon.cancel()
    await asyncio.gather(mon, return_exceptions=True)   # P4 ④：同 run_level——cancel 后 await 兜底清理
    bench.fh.close()
    summary["wall_seconds"] = round(time.time() - started, 1)
    if interrupted:
        summary["stopped_early"] = True
    dump_summary(summary, args)
    print("=== SUMMARY ===", flush=True)
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


def level_summary(bench: Bench, name: str, qps: float, launched: int, wall: float):
    # 从 sent.jsonl 读本级记录（fh 已 flush；重读文件保证完整）
    recs = []
    with open(os.path.join(bench.args.out_dir, "sent.jsonl"), encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["level"] == name and r.get("msgid", "").startswith(f"BENCH-{bench.args.tag or 'S'}-{bench.run_id}"):
                recs.append(r)
    lats = sorted(r["ack_ms"] for r in recs if r.get("ack_ms") is not None)
    acked = [r for r in recs if r["status"] == 200]
    accepted = [r for r in acked if r["ack_class"] == "empty"]
    acc_lats = sorted(r["ack_ms"] for r in accepted if r.get("ack_ms") is not None)
    codes = collections.Counter(f'{r["status"]}' for r in recs)
    classes = collections.Counter(r["ack_class"] for r in recs)
    return {
        "level": name, "qps_target": qps, "wall_s": round(wall, 1),
        "actual_qps": round(launched / wall, 1) if wall else None,
        "launched": launched, "recorded": len(recs),
        "status_codes": dict(codes), "ack_class": dict(classes),
        "lat_ms_all": {"p50": pct(lats, .5), "p95": pct(lats, .95), "p99": pct(lats, .99), "max": lats[-1] if lats else None},
        "lat_ms_accepted": {"p50": pct(acc_lats, .5), "p95": pct(acc_lats, .95), "p99": pct(acc_lats, .99), "max": acc_lats[-1] if acc_lats else None},
    }


def parse_args():
    p = argparse.ArgumentParser(description="压测负载发生器（详见文件头）")
    p.add_argument("--base-url", required=True, help="relay 地址，如 http://127.0.0.1:38080")
    p.add_argument("--bot-key", required=True)
    p.add_argument("--token", required=True)
    p.add_argument("--aes-key", required=True, help="43 位 EncodingAESKey")
    p.add_argument("--levels", default="50,100,200,300,500", help="阶梯 QPS 逗号分隔")
    p.add_argument("--level-seconds", type=float, default=600)
    p.add_argument("--cooldown", type=float, default=120, help="级间冷却秒")
    p.add_argument("--qps", type=float, default=0, help="非 0 时定速单级模式（优先于 --levels）")
    p.add_argument("--duration", type=float, default=600, help="定速模式时长")
    p.add_argument("--conns", type=int, default=256)
    p.add_argument("--timeout", type=float, default=10)
    p.add_argument("--user-pool", type=int, default=5000, help="userId 随机域大小（分散限流键）")
    p.add_argument("--chat-pool", type=int, default=500)
    p.add_argument("--chat-prefix", default="oc_bench",
                   help="chatId 前缀（S11 滚动 chatId：每小时换前缀=全新分片 key 批次）")
    p.add_argument("--msg-bytes", type=int, default=128)
    p.add_argument("--stream-ratio", type=float, default=0.0, help="流式消息占比（0.01=1%%）；流式延迟专项/伴流须配 1.0——混合占比下延迟分位混入非流式 reply 类，拆分要手工提取（S1 教训）")
    p.add_argument("--response-sink", default="http://127.0.0.1:9201/wecom-sink")
    p.add_argument("--resend-ratio", type=float, default=0.0, help="S5：同 msgid 重发占比")
    p.add_argument("--out-dir", default="/tmp/bench")
    p.add_argument("--tag", default=None, help="场景标签（msgid 前缀与目录用，如 S1）")
    return p.parse_args()


if __name__ == "__main__":
    sys.exit(asyncio.run(main_async()) or 0)
