#!/usr/bin/env python3
"""独立计算企微回调加解密测试向量（Python + openssl，与 Java 实现交叉验证）。

用法：python3 tools/crypto_vectors.py
输出：单测硬编码期望值（密文 Base64 / 签名 SHA1）。
"""
import base64
import hashlib
import subprocess
import sys

AES_KEY_43 = "jWmYm7qr5nMoAUwZRjGtBxmve3R3ZQi9siydaHCo8yQ"  # 官方文档示例 Key
TOKEN = "QDG6eK"                                              # 官方文档示例 token
CORP_ID = "wx5823bf96d3bd56c7"                                # 官方文档示例 CorpID
TIMESTAMP = "1600000000"
NONCE = "nonce123"
FIXED_RANDOM = bytes(range(16))                                # 确定性随机前缀 00..0f

SMART_PLAIN = '{"msgtype":"text","text":{"content":"hello relay"}}'
APP_PLAIN = '<xml><Content><![CDATA[hello]]></Content></xml>'


def pkcs7_pad(data: bytes, block: int = 32) -> bytes:
    amount = block - (len(data) % block)
    return data + bytes([amount] * amount)


def aes_cbc_b64(padded: bytes, key: bytes) -> str:
    """openssl AES-256-CBC NoPadding，IV=key 前 16 字节（企微协议）"""
    out = subprocess.run(
        ["openssl", "enc", "-aes-256-cbc", "-K", key.hex(), "-iv", key.hex()[:32], "-nopad", "-base64", "-A"],
        input=padded, capture_output=True, check=True)
    return out.stdout.decode().strip()


def encrypt_envelope(plain: str, receiveid: str) -> str:
    key = base64.b64decode(AES_KEY_43 + "=")
    msg = plain.encode()
    framed = FIXED_RANDOM + len(msg).to_bytes(4, "big") + msg + receiveid.encode()
    return aes_cbc_b64(pkcs7_pad(framed), key)


def signature(encrypt: str) -> str:
    parts = sorted([TOKEN, TIMESTAMP, NONCE, encrypt])
    return hashlib.sha1("".join(parts).encode()).hexdigest()


def main():
    smart_cipher = encrypt_envelope(SMART_PLAIN, "")
    app_cipher = encrypt_envelope(APP_PLAIN, CORP_ID)
    print(f"AES_KEY_43 len = {len(AES_KEY_43)}")
    print(f"SMART_CIPHER  = {smart_cipher}")
    print(f"APP_CIPHER    = {app_cipher}")
    print(f"SMART_SIG     = {signature(smart_cipher)}")
    print(f"APP_SIG       = {signature(app_cipher)}")
    # 附带一个与密文无关的纯签名向量（smart 回调验签用）
    some_cipher = "Rbn8hM2LHhWrdof3Q4UWwM5hYGeLbW9iRr7bKgeWZzCw=="
    print(f"PLAIN_SIG     = {signature(some_cipher)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
