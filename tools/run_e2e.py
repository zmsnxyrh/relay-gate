#!/usr/bin/env python3
"""run_e2e：端到端场景编排。

场景：
  basic     echostr 验证 + 智能机器人文本消息投递（断言 agent 收到且字段完整）
  dedup     同 msgid 重发两次（断言 agent 只收一条：relay 去重键拦截）
  ratelimit 连发超用户配额（断言回调收到「繁忙」提示应答）
  oversize  超长消息（断言「消息过长」提示）
  stream    流式全链路：消息 → 占位 → agent append → 拉取到 finish
  app       自建应用 XML 回调（echo 验证 + 消息投递）
  ws-basic  长连接订阅 + 推消息（断言 agent 收到含 reqId + 先落盘后推首帧）
  ws-stream 长连接流式：append 多批 → 3s 节流合并 + 全量内容 + finish 单帧收口
  ws-dedup  长连接断线重连后同 msgid 重推 → 单次投递
  ws-send   /api/v1/send → aibot_respond_msg 帧；二次 send → used 错误码
  ws-welcome enter_chat → 5s 内欢迎语帧

用法：
  python3 tools/run_e2e.py basic --relay http://127.0.0.1:8080 --agent http://127.0.0.1:9001 \
      --bot-key demo-smart --token demo-token --aes-key <43位> --api-key demo-agent-key
  python3 tools/run_e2e.py ws-basic --relay http://127.0.0.1:8080 --api-key demo-agent-key \
      --admin-token <RELAY_ADMIN_TOKEN>
  （mock_wecom/mock_wecom_ws/mock_agent 子进程由本脚本按需拉起；ws-* 场景需 relay
   以 local profile 启动——relay.longconn.ws-url 已指向 ws://127.0.0.1:9101）

注意：degraded/WAL/哨兵切换/PG 停机等故障注入场景需人工配合操作中间件，脚本不自动化
。
"""
import argparse
import json
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

PASS = []
FAIL = []


def check(name, ok, detail=""):
    (PASS if ok else FAIL).append(name)
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def fetch_json(url):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read())


def wait_messages(agent, expect=1, deadline=15):
    """轮询 agent /messages 直到条数达标"""
    end = time.time() + deadline
    while time.time() < end:
        try:
            data = fetch_json(f"{agent}/messages")
            if len(data.get("messages", [])) >= expect:
                return data["messages"]
        except Exception:
            pass
        time.sleep(0.3)
    return fetch_json(f"{agent}/messages")["messages"]


def wait_message_by(agent, content, deadline=15):
    """轮询直到出现指定 content 的消息（delta 口径：共享常驻 mock 的历史消息不干扰断言）"""
    end = time.time() + deadline
    while time.time() < end:
        try:
            messages = fetch_json(f"{agent}/messages").get("messages", [])
            hit = [m for m in messages if m.get("content") == content]
            if hit:
                return hit
        except Exception:
            pass
        time.sleep(0.3)
    try:
        return [m for m in fetch_json(f"{agent}/messages")["messages"]
                if m.get("content") == content]
    except Exception:
        return []


def spawn_agent(args):
    proc = subprocess.Popen([
        sys.executable, "tools/mock_agent.py",
        "--port", str(args.wb_port), "--api-key", args.api_key,
        "--relay-url", args.relay, "--auto-reply", "none",
    ], stderr=subprocess.DEVNULL)
    time.sleep(0.5)
    return proc


def run_mock(args, command, extra):
    cmd = [sys.executable, "tools/mock_wecom.py", command,
           "--base-url", args.relay, "--bot-key", args.bot_key,
           "--token", args.token, "--aes-key", args.aes_key] + extra
    return subprocess.run(cmd, capture_output=True, text=True)


def scenario_basic(args):
    r = run_mock(args, "verify", [])
    check("echostr 验证", r.returncode == 0, r.stdout.strip())
    # 唯一标记（delta 口径）：共享常驻 mock 下绝对计数会被历史消息误挂
    marker = f"e2e-基础链路-{int(time.time() * 1000)}"
    r = run_mock(args, "send-text", ["--content", marker])
    check("智能机器人消息 ACK 200", r.returncode == 0, r.stdout.strip())
    hits = wait_message_by(args.agent, marker)
    check("agent 收到 1 条", len(hits) == 1, f"实际 {len(hits)} 条（按唯一标记）")
    if hits:
        m = hits[0]
        fields_ok = all(m.get(k) for k in ("botKey", "msgId", "messageId", "msgType", "ts"))
        check("字段完整（botKey/msgId/messageId/msgType/ts）", fields_ok, json.dumps(m, ensure_ascii=False)[:120])
        check("raw 恒存", bool(m.get("raw")))
        # v2.18 ts 语义自证：tsSource 存在且 ∈ {wecom, relay_ingest}（mock 智能机器人 JSON 自造了
        # create_time 候选 → 实测 wecom；真实协议无时间字段恒 relay_ingest，由单测与终验覆盖）
        check("tsSource 存在且值域合法", m.get("tsSource") in ("wecom", "relay_ingest"),
              f"实际 {m.get('tsSource')!r}")


def scenario_dedup(args):
    fixed = "DEDUP-FIXED-MSGID-1"
    run_mock(args, "send-text", ["--msg-id", fixed, "--content", "第一条"])
    time.sleep(1)
    run_mock(args, "send-text", ["--msg-id", fixed, "--content", "重复条"])
    messages = wait_messages(args.agent, 2, deadline=5)
    same = [m for m in messages if m.get("msgId") == fixed]
    check("同 msgid 重发只投递一次", len(same) == 1, f"实际 {len(same)} 条")


def scenario_ratelimit(args):
    """连发 10 条（用户级默认 2/s burst4 → 后续应回繁忙提示）"""
    busy_seen = False
    for _ in range(10):
        r = run_mock(args, "send-text", ["--content", "压测条"])
        if "繁忙" in r.stdout or "使用人数较多" in r.stdout:
            busy_seen = True
            break
    check("超限回调繁忙提示", busy_seen)


def scenario_oversize(args):
    r = run_mock(args, "send-text", ["--content", "长" * 40000])
    check("超长消息回提示", "过长" in r.stdout or "精简" in r.stdout, r.stdout.strip()[:80])


def scenario_stream(args):
    # 流式全链路：投递按 bot 实际配置走主 agent（9001）；append 由场景直连 relay API
    # 驱动（不再依赖 per-mock auto-reply——bot 的 agentBaseUrl 指向不由场景控制）
    try:
        marker = f"流式链路-{int(time.time() * 1000)}"   # 唯一标记：delta 口径防共享 mock 历史干扰
        r = run_mock(args, "send-text", ["--content", marker])
        check("流式消息 ACK", r.returncode == 0)
        messages = wait_message_by(args.agent, marker)
        check("agent 收到流式消息", len(messages) >= 1)
        if messages:
            message_id = messages[-1].get("messageId")
            for chunk, finish in [("第一段", False), ("第二段", False), ("完。", True)]:
                body = json.dumps({"content": chunk, "finish": finish}).encode()
                req = urllib.request.Request(
                    f"{args.relay}/api/v1/stream/{message_id}/append", data=body,
                    headers={"X-Api-Key": args.api_key, "Content-Type": "application/json"},
                    method="POST")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    if resp.status != 200:
                        check(f"append {chunk}", False, f"status={resp.status}")
                        return
            r = run_mock(args, "stream-pull", ["--message-id", message_id, "--max-rounds", "40"])
            check("拉取到 finish 收尾", r.returncode == 0,
                  r.stdout.strip().splitlines()[-1] if r.stdout else "")
    finally:
        pass


def scenario_app(args):
    r = run_mock(args, "app-verify", ["--corp-id", args.corp_id])
    check("自建应用 echostr 验证", r.returncode == 0, r.stdout.strip())
    r = run_mock(args, "app-text", ["--corp-id", args.corp_id, "--content", "app 消息"])
    check("自建应用消息 ACK", r.returncode == 0, r.stdout.strip())
    messages = wait_messages(args.agent, 1)
    check("agent 收到 app 消息", len(messages) >= 1)
    if messages:
        # v2.18 ts 语义自证：app 回调 XML 带 CreateTime → wecom
        check("tsSource=wecom（app CreateTime）", messages[-1].get("tsSource") == "wecom",
              f"实际 {messages[-1].get('tsSource')!r}")


# ---------------------------------------------------------------------------
# 长连接场景


class _NoProc:
    """远端常驻 mock 模式下的哑进程（kill() 空操作，兼容各场景的清理调用）"""

    def kill(self):
        pass


def _dev_ip():
    """开发机 LAN IP（relay 远程/容器化时，upsert 的 mock 回指地址用；mock 均绑 0.0.0.0）"""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    finally:
        s.close()


def _relay_facing_wb_url(args):
    """upsert 给 relay 的 agent 地址：relay 远程（--ws-host 非 127.0.0.1）时，
    本场景拉起的 127.0.0.1 mock 对容器不可达 → 改写为开发机 LAN IP（本地断言仍走 127.0.0.1）"""
    url = args.agent or ""
    if args.ws_host != "127.0.0.1" and url.startswith("http://127.0.0.1:"):
        url = url.replace("http://127.0.0.1:", f"http://{_dev_ip()}:", 1)
    return url


def ws_frames(args):
    """控制端口拉全量帧记录"""
    return fetch_json(f"http://{args.ws_host}:{args.ws_ctrl}/frames").get("frames", [])


def ws_push(args, path, payload):
    req = urllib.request.Request(f"http://{args.ws_host}:{args.ws_ctrl}{path}",
                                 data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())


def ws_spawn_mock(args):
    """拉起长连接网关 mock + 经 admin 端点 upsert longconn bot 配置"""
    # 清残留实例（上次异常退出可能占着 9101/9102，新 mock bind 失败且无感知）
    if args.ws_host != "127.0.0.1":
        proc = None   # mock 常驻远端（服务器），本机不拉起，仅做 upsert
    else:
        subprocess.run(["pkill", "-9", "-f", "mock_wecom_ws.py"], capture_output=True)
        time.sleep(0.3)
        proc = subprocess.Popen([
            sys.executable, "tools/mock_wecom_ws.py",
            "--port", str(args.ws_port), "--ctrl-port", str(args.ws_ctrl),
            "--bot-id", args.ws_bot_id, "--secret", args.ws_secret,
        ], stderr=subprocess.DEVNULL)
        time.sleep(0.5)
    body = json.dumps({
        "botKey": args.ws_bot_key, "type": "smart", "corpId": "ww_demo_corp",
        "connectionMode": "longconn", "wsBotId": args.ws_bot_id, "wsSecret": args.ws_secret,
        "agentBaseUrl": _relay_facing_wb_url(args), "agentApiKey": args.api_key,
        "allowedMsgTypes": "text", "streaming": True, "enabled": True,
    }).encode()
    req = urllib.request.Request(f"{args.relay}/admin/bot", data=body,
                                 headers={"X-Admin-Token": args.admin_token,
                                          "Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        result = json.loads(resp.read())
    if not result.get("refreshed"):
        print(f"警告：配置刷新返回 refreshed={result.get('refreshed')}（LongConnManager 下一周期 ≤30s 生效）")
    return proc if proc is not None else _NoProc()


def ws_wait_subscribed(args, deadline=40):
    """等 relay 完成订阅（出现 aibot_subscribe 的 errcode=0 ack）"""
    end = time.time() + deadline
    while time.time() < end:
        acks = [f for f in ws_frames(args)
                if f["dir"] == "out" and f["frame"].get("cmd") == "aibot_subscribe"
                and f["frame"].get("errcode") == 0]
        if acks:
            return acks[-1]
        time.sleep(0.5)
    return None


def ws_wait_frame(args, predicate, deadline=15):
    """轮询帧记录直到谓词命中，返回首帧条目（超时 None）"""
    end = time.time() + deadline
    while time.time() < end:
        hit = [f for f in ws_frames(args) if predicate(f)]
        if hit:
            return hit[0]
        time.sleep(0.3)
    return None


def ws_respond_frames(args, mid):
    """relay 发出的 aibot_respond_msg 帧（mock 记录视角 dir=in；按 stream.id/messageId 过滤）"""
    frames = ws_frames(args)
    sent = [f for f in frames if f["dir"] == "in" and f["frame"].get("cmd") == "aibot_respond_msg"]
    by_mid = [f for f in sent
              if (f["frame"].get("body", {}).get("stream") or {}).get("id") == mid]
    return by_mid if by_mid else sent


def scenario_ws_basic(args):
    ws_proc = ws_spawn_mock(args)
    try:
        ack = ws_wait_subscribed(args)
        check("WS 订阅成功（errcode=0 ack）", ack is not None)
        msgid = f"WS-BASIC-{int(time.time())}"
        t_push = time.time()   # 远端常驻 mock 帧记录跨场景累积，仅统计本次推送之后的帧（-2s 容跨机钟差）
        ws_push(args, "/push/msg", {"msgid": msgid, "content": "ws-basic 长连接链路"})
        # 同时盯 agent 与首帧：先落盘后推帧
        # 注意方向：mock 记录 dir=in 才是 relay 发出的 respond 帧
        first_frame_ts, wb_seen_at = None, None
        end = time.time() + 15
        while time.time() < end and (first_frame_ts is None or wb_seen_at is None):
            frames = ws_frames(args)
            hits = [f for f in frames if f["dir"] == "in"
                    and f["frame"].get("cmd") == "aibot_respond_msg"
                    and (f["frame"].get("body", {}).get("stream") or {}).get("id")
                    and f["ts"] >= t_push - 2]
            if hits and first_frame_ts is None:
                first_frame_ts = hits[0]["ts"]
            messages = fetch_json(f"{args.agent}/messages").get("messages", [])
            if wb_seen_at is None and any(m.get("msgId") == msgid for m in messages):
                wb_seen_at = time.time()
            time.sleep(0.2)
        check("agent 收到长连接消息", wb_seen_at is not None)
        if wb_seen_at is not None:
            m = next(m for m in fetch_json(f"{args.agent}/messages")["messages"]
                     if m.get("msgId") == msgid)
            check("投递契约含 reqId", bool(m.get("reqId")), str(m.get("reqId"))[:20])
        check("流式首帧已推（占位 content=空）", first_frame_ts is not None)
        if first_frame_ts is not None and wb_seen_at is not None:
            # 首帧不得早于投递可见；容差 1.5s——轮询粒度 0.2s，且 relay 容器化/跨机时
            # 投递经 Stream 消费者+跨机一跳，可见时间晚于同机直连（0.5s 容差在同机部署下够用）
            check("先落盘后推首帧（首帧 ts ≥ 投递可见）", first_frame_ts >= wb_seen_at - 1.5,
                  f"首帧 {first_frame_ts} vs 投递 {round(wb_seen_at, 2)}")
    finally:
        ws_proc.kill()


def scenario_ws_stream(args):
    # 流式回复的 agent（收到即 append 三批收尾，0.2s 间隔 → 3s 节流应合并）
    wb = subprocess.Popen([
        sys.executable, "tools/mock_agent.py",
        "--port", str(args.wb_port + 2), "--api-key", args.api_key,
        "--relay-url", args.relay, "--auto-reply", "stream",
    ], stderr=subprocess.DEVNULL)
    ws_proc = None
    orig_agent = args.agent
    try:
        time.sleep(0.5)
        args.agent = f"http://127.0.0.1:{args.wb_port + 2}"
        ws_proc = ws_spawn_mock(args)
        check("WS 订阅成功", ws_wait_subscribed(args) is not None)
        msgid = f"WS-STREAM-{int(time.time())}"
        ws_push(args, "/push/msg", {"msgid": msgid, "content": "ws-stream 流式链路"})
        messages = wait_messages(args.agent, 1)
        check("agent 收到流式消息", len(messages) >= 1)
        mid = messages[-1].get("messageId") if messages else None
        # 等 finish 收口帧（append 3 批 0.6s + tick 500ms + 节流 3s → ≤8s）
        end = time.time() + 15
        frames = []
        while time.time() < end:
            frames = ws_respond_frames(args, mid)
            if any((f["frame"]["body"].get("stream") or {}).get("finish") for f in frames):
                break
            time.sleep(0.3)
        stream_frames = [f["frame"]["body"]["stream"] for f in frames if "stream" in f["frame"].get("body", {})]
        check("finish 单帧收口存在", any(s.get("finish") for s in stream_frames),
              json.dumps(stream_frames, ensure_ascii=False)[:160])
        if stream_frames:
            finish = [s for s in stream_frames if s.get("finish")][0]
            check("finish 帧内容为全量（三段俱全）",
                  all(w in finish.get("content", "") for w in ("第一段", "第二段", "完。")),
                  finish.get("content", "")[:60])
            check("首帧为空内容占位", stream_frames[0].get("content") == "")
            # 3s 节流：相邻出站刷新帧间隔 ≥2.9s（首帧→刷新允许任意，刷新→finish 由 tick 驱动）
            refresh = [f["ts"] for f in frames
                       if not f["frame"]["body"]["stream"].get("finish")
                       and f["frame"]["body"]["stream"].get("content")]
            if len(refresh) >= 2:
                gap = refresh[1] - refresh[0]
                check("刷新帧 ≥3s 节流合并", gap >= 2.9, f"间隔 {gap:.1f}s")
            else:
                check("刷新帧 3s 节流合并（0.6s 内三批 → ≤1 刷新帧）", len(frames) <= 3,
                      f"总帧数 {len(frames)}")
    finally:
        args.agent = orig_agent
        if ws_proc:
            ws_proc.kill()
        wb.kill()


def scenario_ws_dedup(args):
    ws_proc = ws_spawn_mock(args)
    try:
        check("WS 首次订阅成功", ws_wait_subscribed(args) is not None)
        msgid = f"WS-DEDUP-{int(time.time())}"
        ws_push(args, "/push/msg", {"msgid": msgid, "content": "断线重连去重"})
        # 按 msgid 等待（agent 含历史消息，条数等待会立即返回误判）
        end = time.time() + 15
        while time.time() < end:
            messages = fetch_json(f"{args.agent}/messages")["messages"]
            if any(m.get("msgId") == msgid for m in messages):
                break
            time.sleep(0.3)
        check("重连前收到 1 条", any(m.get("msgId") == msgid for m in messages))
        # 模拟平台断连 → relay 退避重连（1s/2s…）→ 等第二次订阅 ack
        first_ts = ws_wait_subscribed(args)["ts"]
        ws_push(args, "/disconnect", {})
        end = time.time() + 30
        resub = None
        while time.time() < end:
            acks = [f for f in ws_frames(args)
                    if f["dir"] == "out" and f["frame"].get("cmd") == "aibot_subscribe"
                    and f["frame"].get("errcode") == 0 and f["ts"] > first_ts + 1]
            if acks:
                resub = acks[0]
                break
            time.sleep(0.5)
        check("断线后重连再订阅", resub is not None)
        if resub is not None:
            ws_push(args, "/push/msg", {"msgid": msgid, "content": "重连后重复推"})
            time.sleep(4)
            same = [m for m in fetch_json(f"{args.agent}/messages")["messages"]
                    if m.get("msgId") == msgid]
            check("同 msgid 重推只投递一次", len(same) == 1, f"实际 {len(same)} 条")
    finally:
        ws_proc.kill()


def scenario_ws_send(args):
    ws_proc = ws_spawn_mock(args)
    try:
        check("WS 订阅成功", ws_wait_subscribed(args) is not None)
        msgid = f"WS-SEND-{int(time.time())}"
        ws_push(args, "/push/msg", {"msgid": msgid, "content": "send 寻址"})
        messages = wait_messages(args.agent, 1)
        mid = messages[-1].get("messageId")
        # 一次性回复：relay 应经长连接发 aibot_respond_msg
        def post_send():
            body = json.dumps({"messageId": mid, "msgType": "text",
                               "content": "E2E 长连接回复"}).encode()
            req = urllib.request.Request(f"{args.relay}/api/v1/send", data=body,
                                         headers={"X-Api-Key": args.api_key,
                                                  "Content-Type": "application/json"},
                                         method="POST")
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    return resp.status
            except urllib.error.HTTPError as e:
                return e.code
        status = post_send()
        check("/api/v1/send 200", status == 200, f"status={status}")
        hit = ws_wait_frame(args, lambda f: f["dir"] == "in"
                            and f["frame"].get("cmd") == "aibot_respond_msg"
                            and "E2E 长连接回复" in json.dumps(f["frame"], ensure_ascii=False),
                            deadline=10)
        check("send 经长连接出站 respond_msg 帧", hit is not None)
        # 二次 send 同 messageId → used 错误码
        status2 = post_send()
        check("二次 send 被拒（used，非 200）", status2 != 200, f"status={status2}")
    finally:
        ws_proc.kill()


def scenario_ws_welcome(args):
    ws_proc = ws_spawn_mock(args)
    try:
        check("WS 订阅成功", ws_wait_subscribed(args) is not None)
        start = time.time()
        ws_push(args, "/push/event", {"eventtype": "enter_chat"})
        hit = ws_wait_frame(args, lambda f: f["dir"] == "in"
                            and f["frame"].get("cmd") == "aibot_respond_welcome_msg",
                            deadline=6)
        check("enter_chat 5s 内回欢迎语帧", hit is not None and hit["ts"] - start <= 5,
              f"延迟 {round(hit['ts'] - start, 1) if hit else '>6'}s")
    finally:
        ws_proc.kill()


def scenario_ws_stream_takeover(args):
    """流式中途被踢 → 同实例让主重抢 → 复位清空（activeCount=0）→ 扫描认领 → 同 req_id 续推
    """
    # 不收尾的流式 agent：留「在途未收口」会话给接管
    wb = subprocess.Popen([
        sys.executable, "tools/mock_agent.py",
        "--port", str(args.wb_port + 3), "--api-key", args.api_key,
        "--relay-url", args.relay, "--auto-reply", "stream-no-finish",
    ], stderr=subprocess.DEVNULL)
    ws_proc = None
    orig_agent = args.agent
    try:
        time.sleep(0.5)
        args.agent = f"http://127.0.0.1:{args.wb_port + 3}"
        ws_proc = ws_spawn_mock(args)
        check("WS 订阅成功", ws_wait_subscribed(args) is not None)
        msgid = f"WS-TAKEOVER-{int(time.time())}"
        ws_push(args, "/push/msg", {"msgid": msgid, "content": "接管续推链路"})
        messages = wait_messages(args.agent, 1)
        mid = messages[-1].get("messageId")
        # 等首个带内容的刷新帧（在途会话已建立、内容已推进）
        def refresh_with_content(f):
            stream = (f["frame"].get("body", {}) or {}).get("stream") or {}
            return (f["dir"] == "in" and f["frame"].get("cmd") == "aibot_respond_msg"
                    and stream.get("id") == mid and stream.get("content")
                    and not stream.get("finish"))
        first_refresh = ws_wait_frame(args, refresh_with_content, deadline=15)
        check("接管前刷新帧已推（在途会话建立）", first_refresh is not None)
        if first_refresh is None:
            return
        first_req_id = first_refresh["frame"]["headers"]["req_id"]

        # 触发官方踢连语义：mock 第二订阅 → relay 收 disconnected_event → 让主（清清单）→ 重抢主
        ws_push(args, "/resubscribe", {})
        # 复位清空断言：被踢后（onLost 即刻清空）至认领前（重抢主 ≥5s tick）窗口内 active 应为 0
        def fetch_active():
            try:
                with urllib.request.urlopen(f"{args.relay}/actuator/prometheus", timeout=3) as resp:
                    for line in resp.read().decode().splitlines():
                        if line.startswith("relay_longconn_active_sessions"):
                            return float(line.rsplit(" ", 1)[1])
            except Exception:
                pass
            return None
        saw_zero = False
        end = time.time() + 12
        while time.time() < end:
            value = fetch_active()
            if value is not None and value == 0:
                saw_zero = True
                break
            time.sleep(0.2)
        check("让主复位清空（activeCount=0 曾出现）", saw_zero)
        # 收口：直接 append finish → 终帧到达（会话完整闭环、无悬挂）。
        # 续推证据 = 终帧本身：认领重建的会话以原 req_id 推送（接管前全量已推、sentLen=content
        # 无断口，故无重推刷新帧——「断口补齐」仅对未推过内容成立，属正确行为）
        body = json.dumps({"content": "接管后收尾", "finish": True}).encode()
        req = urllib.request.Request(f"{args.relay}/api/v1/stream/{mid}/append", data=body,
                                     headers={"X-Api-Key": args.api_key,
                                              "Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            check("接管后 append 收口 200", resp.status == 200)
        finish_hit = ws_wait_frame(args, lambda f: f["dir"] == "in"
                                   and f["frame"].get("cmd") == "aibot_respond_msg"
                                   and ((f["frame"].get("body", {}) or {}).get("stream") or {}).get("id") == mid
                                   and ((f["frame"].get("body", {}) or {}).get("stream") or {}).get("finish"),
                                   deadline=15)
        check("终帧到达（会话收口无悬挂）", finish_hit is not None)
        if finish_hit is not None:
            finish_req_id = finish_hit["frame"]["headers"]["req_id"]
            check("续推沿用原 req_id",
                  finish_req_id == first_req_id, f"{finish_req_id[:12]} vs {first_req_id[:12]}")
            check("终帧内容为全量（含接管前后内容）",
                  "接管前第一段" in (finish_hit["frame"]["body"]["stream"].get("content") or "")
                  and "接管后收尾" in (finish_hit["frame"]["body"]["stream"].get("content") or ""))
    finally:
        args.agent = orig_agent
        if ws_proc:
            ws_proc.kill()
        wb.kill()


def main():
    parser = argparse.ArgumentParser(description="端到端场景编排")
    parser.add_argument("scenario", choices=["basic", "dedup", "ratelimit", "oversize",
                                             "stream", "app", "ws-basic", "ws-stream",
                                             "ws-dedup", "ws-send", "ws-welcome",
                                             "ws-stream-takeover", "all", "ws-all"])
    parser.add_argument("--relay", default="http://127.0.0.1:8080")
    parser.add_argument("--agent", default=None, help="已运行的 agent mock 地址（缺省自动拉起）")
    parser.add_argument("--wb-port", type=int, default=9001)
    parser.add_argument("--bot-key", default="")
    parser.add_argument("--token", default="")
    parser.add_argument("--aes-key", default="")
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--corp-id", default="ww_demo_corp")
    # 长连接场景参数（ws-*）
    parser.add_argument("--admin-token", default="", help="relay /admin token（ws-* 场景必填：upsert bot 配置）")
    parser.add_argument("--ws-port", type=int, default=9101)
    parser.add_argument("--ws-host", default="127.0.0.1",
                        help="长连接 mock 网关主机（mock 跑在服务器时传其 IP；非 127.0.0.1 时不再本地拉起 mock）")
    parser.add_argument("--ws-ctrl", type=int, default=9102)
    parser.add_argument("--ws-bot-key", default="demo-longconn")
    parser.add_argument("--ws-bot-id", default="demo-ws-bot")
    parser.add_argument("--ws-secret", default="demo-ws-secret")
    args = parser.parse_args()

    ws_names = ["ws-basic", "ws-stream", "ws-dedup", "ws-send", "ws-welcome", "ws-stream-takeover"]
    if args.scenario.startswith("ws-") and not args.admin_token:
        print("ws-* 场景需 --admin-token（POST /admin/bot upsert longconn 配置）", file=sys.stderr)
        return 2
    webhook_all = ["basic", "dedup", "ratelimit", "oversize", "stream", "app"]
    if args.scenario == "all":
        names = webhook_all + ws_names
    elif args.scenario == "ws-all":
        names = ws_names
    else:
        names = [args.scenario]
    missing = [n for n in names if not n.startswith("ws-")
               and not (args.bot_key and args.token and args.aes_key)]
    if missing:
        print(f"webhook 场景 {missing} 需 --bot-key/--token/--aes-key", file=sys.stderr)
        return 2

    spawned = None
    try:
        if not args.agent:
            spawned = spawn_agent(args)
            args.agent = f"http://127.0.0.1:{args.wb_port}"
        scenarios = {
            "basic": scenario_basic, "dedup": scenario_dedup, "ratelimit": scenario_ratelimit,
            "oversize": scenario_oversize, "stream": scenario_stream, "app": scenario_app,
            "ws-basic": scenario_ws_basic, "ws-stream": scenario_ws_stream,
            "ws-dedup": scenario_ws_dedup, "ws-send": scenario_ws_send,
            "ws-welcome": scenario_ws_welcome, "ws-stream-takeover": scenario_ws_stream_takeover,
        }
        for name in names:
            print(f"\n===== 场景 {name} =====")
            scenarios[name](args)
    finally:
        if spawned:
            spawned.kill()
    print(f"\n结果：{len(PASS)} 通过 / {len(FAIL)} 失败")
    if FAIL:
        print("失败项：", ", ".join(FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
