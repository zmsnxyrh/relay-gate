package com.relaygate.callback.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

/**
 * 企微回调 AES-256-CBC 加解密原语（两套协议共享）。
 *
 * <p>密文结构：AES-256-CBC(NoPadding) 作用于 PKCS7(块 32) 填充后的
 * random16(16B) + msg_len(4B 网络字节序) + msg + receiveid；
 * 密钥 = Base64(EncodingAESKey + "=") 32 字节，IV = 密钥前 16 字节。</p>
 */
public class AesCrypto {

    /** 企微 PKCS7 填充块大小（32，非标准 AES 块 16） */
    private static final int PKCS7_BLOCK = 32;

    /** 密文帧内随机前缀长度 */
    private static final int RANDOM_LEN = 16;

    /** msg_len 字段长度（网络字节序 4B） */
    private static final int MSG_LEN_BYTES = 4;

    /** 解密后明文最大长度兜底（防 msg_len 字段损坏导致巨量分配） */
    private static final int MAX_PLAINTEXT_LEN = 16 * 1024 * 1024;

    private final SecretKeySpec keySpec;
    private final IvParameterSpec ivSpec;
    private final SecureRandom random;

    /**
     * 以 43 位 EncodingAESKey 构造。
     *
     * @param encodingAesKey 43 位 Base64 字符串（不含填充符）
     * @param random         随机源（可注入确定性实现供单测）
     */
    public AesCrypto(String encodingAesKey, SecureRandom random) {
        if (encodingAesKey == null || encodingAesKey.length() != 43) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "EncodingAESKey 必须为 43 位，实际 " + (encodingAesKey == null ? "null" : encodingAesKey.length()));
        }
        byte[] key;
        try {
            key = Base64.getDecoder().decode(encodingAesKey + "=");
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "EncodingAESKey 非法 Base64", e);
        }
        if (key.length != 32) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "EncodingAESKey 解码后必须 32 字节，实际 " + key.length);
        }
        this.keySpec = new SecretKeySpec(key, "AES");
        this.ivSpec = new IvParameterSpec(Arrays.copyOf(key, 16));
        this.random = random;
    }

    /**
     * 加密消息为 Base64 密文。
     *
     * @param plain     明文（JSON / XML 字符串）
     * @param receiveid 智能机器人传空串；自建应用传 CorpID
     * @return Base64 密文
     */
    public String encrypt(String plain, String receiveid) {
        byte[] plainBytes = plain.getBytes(StandardCharsets.UTF_8);
        byte[] receiveidBytes = (receiveid == null ? "" : receiveid).getBytes(StandardCharsets.UTF_8);

        ByteArrayOutputStream framed = new ByteArrayOutputStream(
                RANDOM_LEN + MSG_LEN_BYTES + plainBytes.length + receiveidBytes.length + PKCS7_BLOCK);
        byte[] rand = new byte[RANDOM_LEN];
        random.nextBytes(rand);
        framed.writeBytes(rand);
        framed.write(intToNetworkBytes(plainBytes.length), 0, MSG_LEN_BYTES);
        framed.writeBytes(plainBytes);
        framed.writeBytes(receiveidBytes);

        byte[] cipherBytes = aesCbc(Cipher.ENCRYPT_MODE, pkcs7Pad(framed.toByteArray()));
        return Base64.getEncoder().encodeToString(cipherBytes);
    }

    /**
     * 解密 Base64 密文并校验 receiveid。
     *
     * @param encryptBase64   Base64 密文
     * @param expectedReceiveid 期望的 receiveid（智能机器人为空串；自建应用为 CorpID）
     * @return 明文消息体
     * @throws RelayException DECRYPT_FAILED：结构损坏/receiveid 不匹配
     */
    public String decrypt(String encryptBase64, String expectedReceiveid) {
        byte[] cipherBytes;
        try {
            cipherBytes = Base64.getDecoder().decode(encryptBase64);
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "密文非法 Base64", e);
        }
        if (cipherBytes.length == 0 || cipherBytes.length % 16 != 0) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "密文长度必须为 16 的倍数，实际 " + cipherBytes.length);
        }
        byte[] framed = pkcs7Unpad(aesCbc(Cipher.DECRYPT_MODE, cipherBytes));
        if (framed.length < RANDOM_LEN + MSG_LEN_BYTES) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "明文帧短于头部 20 字节，实际 " + framed.length);
        }
        int msgLen = networkBytesToInt(framed, RANDOM_LEN);
        if (msgLen < 0 || msgLen > MAX_PLAINTEXT_LEN || RANDOM_LEN + MSG_LEN_BYTES + msgLen > framed.length) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "msg_len 字段越界: " + msgLen);
        }
        String msg = new String(framed, RANDOM_LEN + MSG_LEN_BYTES, msgLen, StandardCharsets.UTF_8);
        String receiveid = new String(framed, RANDOM_LEN + MSG_LEN_BYTES + msgLen,
                framed.length - RANDOM_LEN - MSG_LEN_BYTES - msgLen, StandardCharsets.UTF_8);
        if (!receiveid.equals(expectedReceiveid == null ? "" : expectedReceiveid)) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED,
                    "receiveid 不匹配，期望[" + expectedReceiveid + "] 实际[" + receiveid + "]");
        }
        return msg;
    }

    /** PKCS7 填充（块 32；整块时补整块） */
    private static byte[] pkcs7Pad(byte[] data) {
        int amount = PKCS7_BLOCK - (data.length % PKCS7_BLOCK);
        byte[] padded = Arrays.copyOf(data, data.length + amount);
        Arrays.fill(padded, data.length, padded.length, (byte) amount);
        return padded;
    }

    /** PKCS7 去填充（校验填充值合法性） */
    private static byte[] pkcs7Unpad(byte[] padded) {
        if (padded.length == 0 || padded.length % PKCS7_BLOCK != 0) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "去填充后长度必须为 32 的倍数");
        }
        int amount = padded[padded.length - 1] & 0xFF;
        if (amount < 1 || amount > PKCS7_BLOCK || amount > padded.length) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "PKCS7 填充值非法: " + amount);
        }
        for (int i = padded.length - amount; i < padded.length; i++) {
            if ((padded[i] & 0xFF) != amount) {
                throw new RelayException(ErrorCode.DECRYPT_FAILED, "PKCS7 填充字节不一致");
            }
        }
        return Arrays.copyOf(padded, padded.length - amount);
    }

    private byte[] aesCbc(int mode, byte[] input) {
        try {
            Cipher cipher = Cipher.getInstance("AES/CBC/NoPadding");
            cipher.init(mode, keySpec, ivSpec);
            return cipher.doFinal(input);
        } catch (GeneralSecurityException e) {
            throw new RelayException(ErrorCode.DECRYPT_FAILED, "AES 加解密失败", e);
        }
    }

    private static byte[] intToNetworkBytes(int value) {
        return new byte[]{
                (byte) (value >>> 24), (byte) (value >>> 16), (byte) (value >>> 8), (byte) value};
    }

    private static int networkBytesToInt(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }
}
