#!/usr/bin/env python3
"""mock_agent：模拟后端 agent。

- POST /api/wecom/message：接收 relay 投递（校验 X-Api-Key；按 msgId 幂等去重；
  存内存清单；可配置延迟/失败率模拟重试与死信链路）
- 可选自动回复（--auto-reply）：
  - 流式 bot（按 messageId 判定，收到即 append 若干分片后 finish）
  - 非流式：调 relay /api/v1/send 一次性回复
- GET /messages：查看已收消息（E2E 断言用）
- GET /stats：收包统计

用法：
  python3 tools/mock_agent.py --port 9001 --api-key demo-agent-key \
      --relay-url http://127.0.0.1:8080 --auto-reply stream
"""
import argparse
import json
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# 收到的消息（msgid → body）
RECEIVED = {}
# 投递ID → 是否已自动回复（防重复回复）
REPLIED = {}
STATS = {"received": 0, "duplicates": 0, "failures": 0}
CONFIG = {"api_key": "", "relay_url": "", "auto_reply": "none", "delay_ms": 0, "fail_every": 0}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(f"[agent] {self.command} {self.path}", file=sys.stderr)

    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/messages":
            return self._json(200, {"messages": list(RECEIVED.values())})
        if self.path == "/stats":
            return self._json(200, STATS | {"unique": len(RECEIVED)})
        return self._json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/api/wecom/message":
            return self._json(404, {"error": "not found"})
        if self.headers.get("X-Api-Key", "") != CONFIG["api_key"]:
            return self._json(401, {"error": "bad api key"})
        length = int(self.headers.get("Content-Length", "0"))
        message = json.loads(self.rfile.read(length) or b"{}")

        # 模拟慢消费/失败（重试与死信链路验证）
        if CONFIG["delay_ms"]:
            time.sleep(CONFIG["delay_ms"] / 1000)
        if CONFIG["fail_every"] and (STATS["received"] + 1) % CONFIG["fail_every"] == 0:
            STATS["failures"] += 1
            return self._json(500, {"error": "mock fail"})

        msg_id = str(message.get("msgId", ""))
        STATS["received"] += 1
        if msg_id in RECEIVED:
            STATS["duplicates"] += 1
            print(f"[agent] 重复 msgId={msg_id}（幂等吸收，不重复处理）", file=sys.stderr)
            return self._json(200, {"ok": True, "duplicate": True})
        RECEIVED[msg_id] = message
        # 重排缓冲模拟：按 (botKey, chatId) 打印到达顺序（供乱序专项人工核对）
        print(f"[agent] 收到 bot={message.get('botKey')} chat={message.get('chatId')} "
              f"msgId={msg_id} ts={message.get('ts')} seq={message.get('seq')} "
              f"content={str(message.get('content'))[:30]!r}", file=sys.stderr)

        if CONFIG["auto_reply"] != "none":
            threading.Thread(target=auto_reply, args=(message), daemon=True).start()
        return self._json(200, {"ok": True})


def auto_reply(message):
    """模拟 agent 回复行为：stream（append 分片收尾）/ send（一次性）"""
    message_id = message.get("messageId")
    if not message_id or REPLIED.get(message_id):
        return
    REPLIED[message_id] = True
    relay = CONFIG["relay_url"]
    headers = {"X-Api-Key": CONFIG["api_key"], "Content-Type": "application/json"}
    try:
        if CONFIG["auto_reply"] == "stream":
            for chunk in ["第一段", "第二段", "完。"]:
                body = json.dumps({"content": chunk, "finish": chunk == "完。"}).encode()
                req = urllib.request.Request(f"{relay}/api/v1/stream/{message_id}/append",
                                             data=body, headers=headers, method="POST")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    print(f"[agent] append {chunk!r} -> {resp.status}", file=sys.stderr)
                time.sleep(0.2)
        elif CONFIG["auto_reply"] == "stream-no-finish":
            # E2E ws-stream-takeover：append 两批不收尾——留「在途未收口」会话给接管续推
            for chunk in ["接管前第一段", "接管前第二段"]:
                body = json.dumps({"content": chunk, "finish": False}).encode()
                req = urllib.request.Request(f"{relay}/api/v1/stream/{message_id}/append",
                                             data=body, headers=headers, method="POST")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    print(f"[agent] append {chunk!r} -> {resp.status}", file=sys.stderr)
                time.sleep(0.2)
        elif CONFIG["auto_reply"] == "send":
            body = json.dumps({"messageId": message_id, "msgType": "text",
                               "content": "mock 一次性回复"}).encode()
            req = urllib.request.Request(f"{relay}/api/v1/send", data=body,
                                         headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=5) as resp:
                print(f"[agent] send -> {resp.status}", file=sys.stderr)
    except Exception as e:  # noqa: BLE001
        print(f"[agent] 自动回复失败: {e}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description="agent mock")
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--relay-url", default="http://127.0.0.1:8080")
    parser.add_argument("--auto-reply", choices=["none", "stream", "send", "stream-no-finish"], default="none")
    parser.add_argument("--delay-ms", type=int, default=0, help="模拟慢消费（积压/限流场景）")
    parser.add_argument("--fail-every", type=int, default=0, help="每 N 条失败一次（重试/死信场景）")
    args = parser.parse_args()

    CONFIG.update(api_key=args.api_key, relay_url=args.relay_url,
                  auto_reply=args.auto_reply, delay_ms=args.delay_ms, fail_every=args.fail_every)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print(f"[agent] 监听 :{args.port} auto-reply={args.auto_reply} "
          f"delay={args.delay_ms}ms fail-every={args.fail_every}", file=sys.stderr)
    server.serve_forever()


if __name__ == "__main__":
    main()
