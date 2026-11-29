#!/usr/bin/env python3
"""企微回调加解密 Python 参考实现（tools mock 共用）。

与 Java 侧 com.relaygate.callback.crypto 算法一致、相互独立实现（交叉验证）：
- 签名：SHA1(字典序升序拼接 token, timestamp, nonce, encrypt)
- 密文：AES-256-CBC(NoPadding) 作用于 PKCS7(块32) 填充的 random16 + msg_len(4B) + msg + receiveid
- 密钥：Base64(EncodingAESKey + "=")，IV = 密钥前 16 字节
AES 计算经 openssl 子进程（零第三方依赖）。
"""
import base64
import hashlib
import subprocess

_BLOCK = 32


def sha1_of_sorted(*parts):
    """企微签名：参与方字典序升序拼接后 SHA1（小写十六进制）"""
    return hashlib.sha1("".join(sorted(parts)).encode()).hexdigest()


def pkcs7_pad(data: bytes, block: int = _BLOCK) -> bytes:
    amount = block - (len(data) % block)
    return data + bytes([amount] * amount)


def pkcs7_unpad(data: bytes, block: int = _BLOCK) -> bytes:
    if not data or len(data) % block:
        raise ValueError("PKCS7 长度非法")
    amount = data[-1]
    if not 1 <= amount <= block or data[-amount:] != bytes([amount] * amount):
        raise ValueError("PKCS7 填充非法")
    return data[:-amount]


def _openssl_aes(padded: bytes, key: bytes, decrypt: bool) -> bytes:
    cmd = ["openssl", "enc", "-aes-256-cbc", "-K", key.hex(), "-iv", key.hex()[:32], "-nopad"]
    if decrypt:
        cmd.append("-d")
    out = subprocess.run(cmd, input=padded, capture_output=True, check=True)
    return out.stdout


def derive_key(encoding_aes_key: str) -> bytes:
    """43 位 EncodingAESKey → 32 字节 AES 密钥"""
    if len(encoding_aes_key) != 43:
        raise ValueError(f"EncodingAESKey 必须为 43 位，实际 {len(encoding_aes_key)}")
    key = base64.b64decode(encoding_aes_key + "=")
    if len(key) != 32:
        raise ValueError("EncodingAESKey 解码后必须 32 字节")
    return key


def encrypt(plain: str, receiveid: str, encoding_aes_key: str, random16: bytes | None = None) -> str:
    """加密为 Base64 密文（random16 可注入确定性前缀）"""
    key = derive_key(encoding_aes_key)
    rand = random16 if random16 is not None else __import__("os").urandom(16)
    msg = plain.encode()
    framed = rand + len(msg).to_bytes(4, "big") + msg + receiveid.encode()
    return base64.b64encode(_openssl_aes(pkcs7_pad(framed), key, False)).decode()


def decrypt(cipher_b64: str, expected_receiveid: str, encoding_aes_key: str) -> str:
    """解密并校验 receiveid"""
    key = derive_key(encoding_aes_key)
    framed = pkcs7_unpad(_openssl_aes(base64.b64decode(cipher_b64), key, True))
    if len(framed) < 20:
        raise ValueError("明文帧过短")
    msg_len = int.from_bytes(framed[16:20], "big")
    if 20 + msg_len > len(framed):
        raise ValueError("msg_len 越界")
    msg = framed[20:20 + msg_len].decode()
    receiveid = framed[20 + msg_len:].decode()
    if receiveid != expected_receiveid:
        raise ValueError(f"receiveid 不匹配：期望[{expected_receiveid}] 实际[{receiveid}]")
    return msg
