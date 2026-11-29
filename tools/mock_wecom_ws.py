#!/usr/bin/env python3
"""mock_wecom_ws：模拟企微智能机器人长连接网关。

- WS 端口（--port）：握手（RFC 6455 Upgrade）+ 帧编解码（客户端帧必掩码/服务端帧不掩码）
  - aibot_subscribe：凭证校验（--bot-id/--secret）→ errcode=0 ack；同 bot 二次订阅先向
    旧连推 disconnected_event 再断开
  - ping：回 errcode=0 ack（req_id 透传）
  - aibot_respond_msg / aibot_respond_welcome_msg：记入 JSONL 并回 errcode=0 ack
- HTTP 控制端口（--ctrl-port）：
  - POST /push/msg        推 aibot_msg_callback（msgid/content/chatid/userid/chattype 可配）
  - POST /push/event      推 aibot_event_callback（eventtype 可配：enter_chat 等）
  - POST /disconnect      模拟平台断连（直接 close，不推事件）
  - GET  /frames          已记录帧（E2E 断言用；等价于 --record JSONL 的同步读）
  - GET  /healthz
- 全量落盘 JSONL（--record）：{ts, dir: in/out, frame}，收发的每一帧都记（断言依据）

用法：
  python3 tools/mock_wecom_ws.py --port 9101 --ctrl-port 9102 \
      --bot-id demo-ws-bot --secret demo-ws-secret --record /tmp/ws_frames.jsonl
"""
import argparse
import asyncio
import base64
import hashlib
import json
import struct
import sys
import time
import uuid

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# 全局状态（单进程单 bot 语义，与官方「同 bot 唯一连」一致）
FRAMES = []            # 已记录帧 [{ts, dir, frame}]
CONNECTIONS = {}       # bot_id → 当前活跃协议对象（新订阅踢旧连）
CONFIG = {"bot_id": "", "secret": "", "record_path": ""}
RECORD_FILE = None


def log(msg):
    print(f"[ws-mock] {msg}", file=sys.stderr, flush=True)


def record(direction, frame):
    entry = {"ts": round(time.time(), 3), "dir": direction, "frame": frame}
    FRAMES.append(entry)
    if RECORD_FILE:
        RECORD_FILE.write(json.dumps(entry, ensure_ascii=False) + "\n")
        RECORD_FILE.flush()
    log(f"{direction} {json.dumps(frame, ensure_ascii=False)[:160]}")


# ---------------------------------------------------------------------------
# WS 帧编解码（RFC 6455，服务端角色）


def accept_key(client_key):
    digest = hashlib.sha1((client_key + WS_GUID).encode()).digest()
    return base64.b64encode(digest).decode()


def encode_frame(opcode, payload: bytes) -> bytes:
    """服务端→客户端：不掩码。opcode 1=text 8=close 9=ping"""
    header = bytes([0x80 | opcode])
    n = len(payload)
    if n < 126:
        header += bytes([n])
    elif n < 1 << 16:
        header += bytes([126]) + struct.pack(">H", n)
    else:
        header += bytes([127]) + struct.pack(">Q", n)
    return header + payload


async def read_frame(reader):
    """读一帧并解掩码；返回 (opcode, payload)。客户端→服务端必须掩码。"""
    head = await reader.readexactly(2)
    fin = head[0] & 0x80
    if not fin:
        # 分片 continuation 不在 mock 协议中出现（relay 单帧文本），按协议错处理
        raise asyncio.IncompleteReadError(head, 2)
    opcode = head[0] & 0x0F
    masked = head[1] & 0x80
    length = head[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", await reader.readexactly(8))[0]
    if masked:
        mask = await reader.readexactly(4)
    payload = await reader.readexactly(length) if length else b""
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


# ---------------------------------------------------------------------------
# 协议会话


def ack_frame(cmd, req_id, errcode=0, errmsg="ok"):
    return {"cmd": cmd, "headers": {"req_id": req_id}, "errcode": errcode, "errmsg": errmsg}


class WsSession:
    """一条已握手连接上的应用会话：处理订阅/心跳/回复，提供推帧。"""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.subscribed_bot = None

    async def send_json(self, frame):
        record("out", frame)
        self.writer.write(encode_frame(1, json.dumps(frame, ensure_ascii=False).encode()))
        await self.writer.drain()

    async def send_close(self, code=1000):
        try:
            self.writer.write(encode_frame(8, struct.pack(">H", code)))
            await self.writer.drain()
            self.writer.close()
        except Exception:  # noqa: BLE001
            pass

    async def push_msg_callback(self, msgid, content, chatid="e2e-chat", userid="e2e-user",
                                chattype="single", aibotid=None):
        """推 aibot_msg_callback"""
        body = {
            "msgid": msgid,
            "aibotid": aibotid or CONFIG["bot_id"],
            "chatid": chatid,
            "chattype": chattype,
            "from": {"userid": userid},
            "msgtype": "text",
            "text": {"content": content},
            "create_time": int(time.time()),
        }
        await self.send_json({"cmd": "aibot_msg_callback",
                              "headers": {"req_id": uuid.uuid4().hex}, "body": body})

    async def push_event_callback(self, eventtype, extra=None):
        event = {"eventtype": eventtype}
        if extra:
            event.update(extra)
        await self.send_json({"cmd": "aibot_event_callback",
                              "headers": {"req_id": uuid.uuid4().hex},
                              "body": {"event": event}})

    async def handle_loop(self):
        while True:
            opcode, payload = await read_frame(self.reader)
            if opcode == 8:  # close
                log("客户端主动关闭")
                return
            if opcode == 9:  # WS 层 ping → pong
                self.writer.write(encode_frame(10, payload))
                await self.writer.drain()
                continue
            if opcode != 1:
                continue
            record("in", json.loads(payload.decode() or "{}"))
            await self.dispatch(json.loads(payload.decode() or "{}"))

    async def dispatch(self, frame):
        cmd = frame.get("cmd", "")
        req_id = (frame.get("headers") or {}).get("req_id")
        body = frame.get("body") or {}
        if cmd == "aibot_subscribe":
            await self.on_subscribe(cmd, req_id, body)
        elif cmd == "ping":
            await self.send_json(ack_frame(cmd, req_id))
        elif cmd in ("aibot_respond_msg", "aibot_respond_welcome_msg"):
            # 回复帧：全量记录（E2E 断言主体），回 0 ack
            await self.send_json(ack_frame(cmd, req_id))
        else:
            log(f"未知 cmd 忽略: {cmd}")

    async def on_subscribe(self, cmd, req_id, body):
        bot_id = str(body.get("bot_id", ""))
        secret = str(body.get("secret", ""))
        if bot_id != CONFIG["bot_id"] or secret != CONFIG["secret"]:
            await self.send_json(ack_frame(cmd, req_id, errcode=40051, errmsg="invalid credential"))
            await self.send_close(1008)
            return
        old = CONNECTIONS.pop(bot_id, None)
        if old is not None and old is not self:
            # 同 bot 二次订阅：旧连推 disconnected_event + 断开（官方踢连语义）
            log(f"bot={bot_id} 新订阅踢旧连")
            try:
                await old.push_event_callback("disconnected_event",
                                              {"ts": int(time.time())})
                await old.send_close(4001)
            except Exception:  # noqa: BLE001
                pass
        self.subscribed_bot = bot_id
        CONNECTIONS[bot_id] = self
        await self.send_json(ack_frame(cmd, req_id))

    def detach(self):
        if self.subscribed_bot and CONNECTIONS.get(self.subscribed_bot) is self:
            del CONNECTIONS[self.subscribed_bot]


async def kick_via_second_subscribe():
    """以第二个客户端身份订阅同 bot：服务端 on_subscribe 踢旧连（disconnected_event + close）后本连退出"""
    reader, writer = await asyncio.open_connection("127.0.0.1", CONFIG["port"])
    key = base64.b64encode(b"0123456789abcdef").decode()
    writer.write((f"GET /ws HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\n"
                  f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                  f"Sec-WebSocket-Version: 13\r\n\r\n").encode())
    await writer.drain()
    data = b""
    while b"\r\n\r\n" not in data:
        data += await reader.read(1024)
    # 客户端→服务端帧须掩码（复用自测的 mask 编码）
    import os as _os
    import struct as _struct
    payload = json.dumps({"cmd": "aibot_subscribe",
                          "headers": {"req_id": "kicker-" + uuid.uuid4().hex[:8]},
                          "body": {"bot_id": CONFIG["bot_id"], "secret": CONFIG["secret"]}}).encode()
    mask = _os.urandom(4)
    header = bytes([0x81])
    n = len(payload)
    if n < 126:
        header += bytes([0x80 | n])
    elif n < 1 << 16:
        header += bytes([0x80 | 126]) + _struct.pack(">H", n)
    else:
        header += bytes([0x80 | 127]) + _struct.pack(">Q", n)
    writer.write(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))
    await writer.drain()
    # 等 ack（旧连在此期间被踢）；随后主动关闭第二连（不留半开连接）
    try:
        await asyncio.wait_for(read_frame(reader), 3)
    except Exception:  # noqa: BLE001
        pass
    writer.write(encode_frame(8, struct.pack(">H", 1000)))
    try:
        await writer.drain()
    except Exception:  # noqa: BLE001
        pass
    writer.close()
    log("第二订阅完成（旧连已被踢）")


async def ws_server(handler_reader, handler_writer):
    """握手 + 会话生命周期"""
    try:
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = await handler_reader.read(4096)
            if not chunk:
                handler_writer.close()
                return
            data += chunk
        request_head = data.split(b"\r\n\r\n", 1)[0].decode("utf-8", "replace")
        headers = {}
        first_line = request_head.splitlines()[0] if request_head else ""
        for line in request_head.splitlines()[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        client_key = headers.get("sec-websocket-key", "")
        if "upgrade" not in headers.get("connection", "").lower() or not client_key:
            handler_writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            await handler_writer.drain()
            handler_writer.close()
            return
        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key(client_key)}\r\n\r\n"
        )
        handler_writer.write(response.encode())
        await handler_writer.drain()
        log(f"握手完成 {first_line}")
        session = WsSession(handler_reader, handler_writer)
        try:
            await session.handle_loop()
        finally:
            session.detach()
            handler_writer.close()
    except (asyncio.IncompleteReadError, ConnectionResetError):
        log("连接断开")
    except Exception as e:  # noqa: BLE001
        log(f"会话异常: {e!r}")


# ---------------------------------------------------------------------------
# HTTP 控制端口（asyncio 手写，避免线程/事件循环混用）


def http_response(status, obj):
    body = json.dumps(obj, ensure_ascii=False).encode()
    text = "OK" if status == 200 else "ERR"
    return (f"HTTP/1.1 {status} {text}\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode() + body


async def ctrl_server(reader, writer):
    try:
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = await reader.read(4096)
            if not chunk:
                writer.close()
                return
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        lines = head.decode().splitlines()
        method, path = lines[0].split(" ")[0], lines[0].split(" ")[1]
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        length = int(headers.get("content-length", "0"))
        while len(rest) < length:
            rest += await reader.read(length - len(rest))
        payload = json.loads(rest[:length] or b"{}")

        session = CONNECTIONS.get(CONFIG["bot_id"])
        if method == "GET" and path == "/healthz":
            writer.write(http_response(200, {"ok": True}))
        elif method == "GET" and path == "/frames":
            writer.write(http_response(200, {"frames": FRAMES}))
        elif method == "POST" and path == "/push/msg":
            if session is None:
                writer.write(http_response(409, {"error": "no active connection"}))
            else:
                await session.push_msg_callback(
                    msgid=payload.get("msgid", f"WS-{uuid.uuid4().hex[:12]}"),
                    content=payload.get("content", ""),
                    chatid=payload.get("chatid", "e2e-chat"),
                    userid=payload.get("userid", "e2e-user"),
                    chattype=payload.get("chattype", "single"))
                writer.write(http_response(200, {"pushed": True}))
        elif method == "POST" and path == "/push/event":
            if session is None:
                writer.write(http_response(409, {"error": "no active connection"}))
            else:
                await session.push_event_callback(
                    payload.get("eventtype", "enter_chat"), payload.get("extra"))
                writer.write(http_response(200, {"pushed": True}))
        elif method == "POST" and path == "/disconnect":
            if session is not None:
                await session.send_close(1001)
                writer.write(http_response(200, {"disconnected": True}))
            else:
                writer.write(http_response(409, {"error": "no active connection"}))
        elif method == "POST" and path == "/resubscribe":
            # E2E ws-stream-takeover：mock 自充第二客户端订阅同 bot——触发官方「同 bot 唯一连」
            # 踢连语义（旧连收 disconnected_event + close），驱动 relay 让主→重抢→接管认领全链
            if session is None:
                writer.write(http_response(409, {"error": "no active connection to kick"}))
            else:
                await kick_via_second_subscribe()
                writer.write(http_response(200, {"kicked": True}))
        else:
            writer.write(http_response(404, {"error": "not found"}))
        await writer.drain()
    except Exception as e:  # noqa: BLE001
        log(f"控制端口异常: {e!r}")
        try:
            writer.write(http_response(500, {"error": str(e)}))
            await writer.drain()
        except Exception:  # noqa: BLE001
            pass
    finally:
        writer.close()


async def main_async(args):
    global RECORD_FILE
    CONFIG.update(bot_id=args.bot_id, secret=args.secret, port=args.port, ctrl_port=args.ctrl_port)
    if args.record:
        RECORD_FILE = open(args.record, "w", encoding="utf-8")
    ws = await asyncio.start_server(ws_server, args.bind, args.port)
    ctrl = await asyncio.start_server(ctrl_server, args.bind, args.ctrl_port)
    log(f"WS :{args.port} 控制 :{args.ctrl_port} bot_id={args.bot_id} "
        f"record={args.record or '无'}")
    async with ws, ctrl:
        await asyncio.gather(ws.serve_forever(), ctrl.serve_forever())


def main():
    parser = argparse.ArgumentParser(description="企微长连接网关 mock")
    parser.add_argument("--port", type=int, default=9101, help="WS 端口")
    parser.add_argument("--bind", default="127.0.0.1", help="监听地址（mock 供其他机器访问时用 0.0.0.0）")
    parser.add_argument("--ctrl-port", type=int, default=9102, help="HTTP 控制端口")
    parser.add_argument("--bot-id", required=True)
    parser.add_argument("--secret", required=True)
    parser.add_argument("--record", default="", help="帧记录 JSONL 路径（收发全量）")
    args = parser.parse_args()
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        log("退出")


if __name__ == "__main__":
    main()
