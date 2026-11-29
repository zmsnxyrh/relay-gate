#!/usr/bin/env python3
"""mock_wecom：模拟企微侧对 relay-gate 回调端点的调用。

能力：
  verify        GET  /callback/{botKey}            echostr URL 验证（断言明文一致）
  send-text     POST /callback/{botKey}            智能机器人文本消息（断言 ACK：流式占位/空/提示）
  send-event    POST /callback/{botKey}            非消息事件（撤回等，断言静默 200）
  stream-pull   POST /callback/{botKey}            流式刷新事件轮询（解密应答，打印增量直到 finish）
  app-verify    GET  /callback/app/{botKey}        自建应用 echostr 验证
  app-text      POST /callback/app/{botKey}        自建应用 XML 消息（断言 ACK/加密提示）

用法示例：
  python3 tools/mock_wecom.py verify   --base-url http://127.0.0.1:8080 --bot-key demo-smart \
      --token demo-token --aes-key 0000000000000000000000000000000000000000000
  python3 tools/mock_wecom.py send-text --base-url http://127.0.0.1:8080 --bot-key demo-smart \
      --token demo-token --aes-key ... --chat-id oc_x --user-id u1 --content "你好"
  python3 tools/mock_wecom.py stream-pull --base-url http://127.0.0.1:8080 --bot-key demo-smart \
      --token demo-token --aes-key ... --message-id <投递ID>
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET

sys.path.insert(0, __import__("pathlib").Path(__file__).parent)
import wx_crypto  # noqa: E402

# 智能机器人 receiveid 固定空串
SMART_RECEIVEID = ""


def http(method: str, url: str, body: bytes | None = None, headers: dict | None = None):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def signed_params(args, encrypt: str) -> dict:
    ts = str(int(time.time()))
    nonce = uuid.uuid4().hex[:16]
    sig = wx_crypto.sha1_of_sorted(args.token, ts, nonce, encrypt)
    return {"msg_signature": sig, "timestamp": ts, "nonce": nonce}


def cmd_verify(args):
    """echostr URL 验证：断言 relay 返回解密明文"""
    echo_plain = f"echo-{uuid.uuid4().hex[:8]}"
    echostr = wx_crypto.encrypt(echo_plain, SMART_RECEIVEID, args.aes_key)
    params = signed_params(args, echostr)
    url = f"{args.base_url}/callback/{args.bot_key}?" + urllib.parse.urlencode(params | {"echostr": echostr})
    status, text = http("GET", url)
    ok = status == 200 and text.strip() == echo_plain
    print(f"[verify] status={status} body={text.strip()[:60]!r} expect={echo_plain!r} -> {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


def build_smart_text(args, msg_id: str | None) -> str:
    payload = {
        "msgid": msg_id or f"MOCK-{uuid.uuid4().hex[:12]}",
        "msgtype": "text",
        "from": {"userid": args.user_id},
        "create_time": int(time.time()),
        "text": {"content": args.content},
    }
    if args.chat_id:
        payload["chatid"] = args.chat_id
    if args.response_url:
        payload["response_url"] = args.response_url
    return json.dumps(payload, ensure_ascii=False)


def cmd_send_text(args):
    """智能机器人文本消息：断言 ACK 口径（流式占位 / 空 / 提示）"""
    plain = build_smart_text(args, args.msg_id)
    encrypt = wx_crypto.encrypt(plain, SMART_RECEIVEID, args.aes_key)
    params = signed_params(args, encrypt)
    body = json.dumps({"encrypt": encrypt, "msgsignature": params["msg_signature"]})
    url = f"{args.base_url}/callback/{args.bot_key}?" + urllib.parse.urlencode(params)
    status, text = http("POST", url, body.encode(), {"Content-Type": "application/json"})
    note = "（空 ACK=非流式或静默拦截）"
    if text.strip():
        reply = decrypt_smart_reply(args, text, params["timestamp"], params["nonce"])
        note = f"解密应答: {reply}"
    print(f"[send-text] status={status} {note}")
    return 0 if status == 200 else 1


def cmd_send_event(args):
    """非消息事件（撤回类）：断言静默 200"""
    plain = json.dumps({"msgtype": "event", "event_type": "recall", "msgid": f"EVT-{uuid.uuid4().hex[:8]}"})
    encrypt = wx_crypto.encrypt(plain, SMART_RECEIVEID, args.aes_key)
    params = signed_params(args, encrypt)
    body = json.dumps({"encrypt": encrypt, "msgsignature": params["msg_signature"]})
    url = f"{args.base_url}/callback/{args.bot_key}?" + urllib.parse.urlencode(params)
    status, text = http("POST", url, body.encode(), {"Content-Type": "application/json"})
    ok = status == 200 and not text.strip()
    print(f"[send-event] status={status} body={text[:40]!r} -> {'PASS（静默+审计）' if ok else 'FAIL'}")
    return 0 if ok else 1


def decrypt_smart_reply(args, body: str, ts: str, nonce: str) -> dict:
    envelope = json.loads(body)
    sig = wx_crypto.sha1_of_sorted(args.token, str(envelope.get("timestamp", ts)),
                                   str(envelope.get("nonce", nonce)), envelope["encrypt"])
    assert sig == envelope["msgsignature"], "被动回复验签失败"
    plain = wx_crypto.decrypt(envelope["encrypt"], SMART_RECEIVEID, args.aes_key)
    return json.loads(plain)


def cmd_stream_pull(args):
    """流式刷新轮询：打印增量直到 finish（模拟企微拉取）"""
    for i in range(args.max_rounds):
        plain = json.dumps({"msgtype": "stream", "stream": {"id": args.message_id}})
        encrypt = wx_crypto.encrypt(plain, SMART_RECEIVEID, args.aes_key)
        params = signed_params(args, encrypt)
        body = json.dumps({"encrypt": encrypt, "msgsignature": params["msg_signature"]})
        url = f"{args.base_url}/callback/{args.bot_key}?" + urllib.parse.urlencode(params)
        status, text = http("POST", url, body.encode(), {"Content-Type": "application/json"})
        if status != 200:
            print(f"[stream-pull] 第{i + 1}轮 HTTP {status} -> FAIL")
            return 1
        reply = decrypt_smart_reply(args, text, params["timestamp"], params["nonce"])
        stream = reply.get("stream", {})
        delta = stream.get("delta", "")
        finish = bool(stream.get("finish"))
        print(f"[stream-pull] 第{i + 1}轮 delta={delta!r} finish={finish}")
        if finish:
            print("[stream-pull] 会话收尾 -> PASS")
            return 0
        time.sleep(args.interval)
    print("[stream-pull] 超轮数未收尾 -> FAIL")
    return 1


def cmd_app_verify(args):
    echo_plain = f"echo-{uuid.uuid4().hex[:8]}"
    echostr = wx_crypto.encrypt(echo_plain, args.corp_id, args.aes_key)
    params = signed_params(args, echostr)
    url = f"{args.base_url}/callback/app/{args.bot_key}?" + urllib.parse.urlencode(params | {"echostr": echostr})
    status, text = http("GET", url)
    ok = status == 200 and text.strip() == echo_plain
    print(f"[app-verify] status={status} body={text.strip()[:60]!r} -> {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


def cmd_app_text(args):
    fields = {
        "ToUserName": args.corp_id,
        "FromUserName": args.user_id,
        "CreateTime": str(int(time.time())),
        "MsgType": "text",
        "Content": args.content,
        "MsgId": args.msg_id or str(int(time.time() * 1000)),
        "AgentID": args.agent_id or "",
    }
    inner = "<xml>" + "".join(
        f"<{k}><![CDATA[{v}]]></{k}>" for k, v in fields.items() if v) + "</xml>"
    encrypt = wx_crypto.encrypt(inner, args.corp_id, args.aes_key)
    params = signed_params(args, encrypt)
    outer = ("<xml><ToUserName><![CDATA[" + args.corp_id + "]]></ToUserName>"
             "<Encrypt><![CDATA[" + encrypt + "]]></Encrypt></xml>")
    url = f"{args.base_url}/callback/app/{args.bot_key}?" + urllib.parse.urlencode(params)
    status, text = http("POST", url, outer.encode(), {"Content-Type": "application/xml"})
    note = "（空 ACK）"
    if text.strip():
        root = ET.fromstring(text)
        reply_encrypt = root.findtext("Encrypt", "")
        reply_sig = root.findtext("MsgSignature", "")
        ts = root.findtext("TimeStamp", params["timestamp"])
        nonce = root.findtext("Nonce", params["nonce"])
        calc = wx_crypto.sha1_of_sorted(args.token, ts, nonce, reply_encrypt)
        assert calc == reply_sig, "被动回复验签失败"
        note = f"解密提示: {wx_crypto.decrypt(reply_encrypt, args.corp_id, args.aes_key)}"
    print(f"[app-text] status={status} {note}")
    return 0 if status == 200 else 1


def main():
    parser = argparse.ArgumentParser(description="企微侧 mock（详见文件头）")
    parser.add_argument("command", choices=["verify", "send-text", "send-event", "stream-pull",
                                            "app-verify", "app-text"])
    parser.add_argument("--base-url", required=True, help="relay 地址，如 http://127.0.0.1:8080")
    parser.add_argument("--bot-key", required=True)
    parser.add_argument("--token", required=True, help="验签 token（明文）")
    parser.add_argument("--aes-key", required=True, help="43 位 EncodingAESKey（明文）")
    parser.add_argument("--corp-id", default="", help="企业 CorpID（自建应用必填）")
    parser.add_argument("--agent-id", default="", help="自建应用 agentId")
    parser.add_argument("--chat-id", default="", help="群聊 ID（单聊省略）")
    parser.add_argument("--user-id", default="mock-user")
    parser.add_argument("--content", default="mock 你好")
    parser.add_argument("--msg-id", default=None, help="指定 msgid（去重场景复用）")
    parser.add_argument("--response-url", default=None, help="注入 mock response_url（send 场景联调）")
    parser.add_argument("--message-id", default=None, help="stream-pull 的投递ID")
    parser.add_argument("--max-rounds", type=int, default=30)
    parser.add_argument("--interval", type=float, default=0.5)
    args = parser.parse_args()

    handlers = {
        "verify": cmd_verify, "send-text": cmd_send_text, "send-event": cmd_send_event,
        "stream-pull": cmd_stream_pull, "app-verify": cmd_app_verify, "app-text": cmd_app_text,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
