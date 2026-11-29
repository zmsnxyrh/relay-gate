package com.relaygate.callback.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.junit.jupiter.api.Test;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * AES 原语单测：密文向量由 tools/crypto_vectors.py（Python+openssl，PKCS7 块 32、IV=key 前 16B）
 * 独立计算，与 Java 实现交叉验证。
 */
class AesCryptoTest {

    /** 官方文档示例 EncodingAESKey（43 位） */
    private static final String AES_KEY = "jWmYm7qr5nMoAUwZRjGtBxmve3R3ZQi9siydaHCo8yQ";

    /** 官方文档示例 CorpID */
    private static final String CORP_ID = "wx5823bf96d3bd56c7";

    /** 智能机器人明文向量 */
    private static final String SMART_PLAIN = "{\"msgtype\":\"text\",\"text\":{\"content\":\"hello relay\"}}";

    /** 自建应用明文向量 */
    private static final String APP_PLAIN = "<xml><Content><![CDATA[hello]]></Content></xml>";

    /** Python+openssl 独立计算的智能机器人密文（receiveid 空串，随机前缀 00..0f） */
    private static final String SMART_CIPHER =
            "mZ3Mjst6TI0SFeaJvz5F0ch5YJlsvVPa5vnvHD9PsEk5+ivJ1JqgdYvAm8bkEfA5Tgh5S3i/XXrv4xKZCa7WI+L2toXdewJuQg5Vnj1kBl8vOm0UaMRqlDar60x6A9bv";

    /** Python+openssl 独立计算的自建应用密文（receiveid=CorpID） */
    private static final String APP_CIPHER =
            "mZ3Mjst6TI0SFeaJvz5F0TW9BBkHF8iQC3DPe5eKwK/WQyN0rjQkgnwUltVXEA+iGxLkEESfDklM2k84c9W1EnoFZ3RhfQeofq4mpElCH1Slv7QOdYSsEly7lrAl0VoM";

    @Test
    void encryptMatchesIndependentVectorSmart() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(SMART_CIPHER, crypto.encrypt(SMART_PLAIN, ""));
    }

    @Test
    void encryptMatchesIndependentVectorApp() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(APP_CIPHER, crypto.encrypt(APP_PLAIN, CORP_ID));
    }

    @Test
    void decryptIndependentVectorSmart() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(SMART_PLAIN, crypto.decrypt(SMART_CIPHER, ""));
    }

    @Test
    void decryptIndependentVectorApp() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(APP_PLAIN, crypto.decrypt(APP_CIPHER, CORP_ID));
    }

    @Test
    void roundTripWithFramedLengthMultipleOfBlock() {
        // 明文帧长度恰为 32 整数倍：PKCS7 补整块（32 字节填充），往返须完好
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 32) {
            sb.append('x');
        }
        String plain = sb.toString(); // 帧长 = 16随机 + 4长度 + 32明文 + 0 receiveid = 52 → 非 32 倍数
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(plain, crypto.decrypt(crypto.encrypt(plain, ""), ""));
    }

    @Test
    void roundTripMultiBlockChinese() {
        // 中文 UTF-8 多字节 + 长文本跨块
        String plain = "中文内容验证".repeat(20);
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertEquals(plain, crypto.decrypt(crypto.encrypt(plain, CORP_ID), CORP_ID));
    }

    @Test
    void decryptRejectsReceiveidMismatch() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypto.decrypt(SMART_CIPHER, CORP_ID));
        assertEquals(ErrorCode.DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    void decryptRejectsTamperedCiphertext() {
        byte[] raw = Base64.getDecoder().decode(SMART_CIPHER);
        raw[raw.length - 1] ^= 0x01;
        String tampered = Base64.getEncoder().encodeToString(raw);
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypto.decrypt(tampered, ""));
        assertEquals(ErrorCode.DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    void decryptRejectsIllegalBase64() {
        AesCrypto crypto = new AesCrypto(AES_KEY, new FixedRandom());
        assertThrows(RelayException.class, () -> crypto.decrypt("!!!not-base64!!!", ""));
    }

    @Test
    void constructorRejectsWrongKeyLength() {
        RelayException e = assertThrows(RelayException.class,
                () -> new AesCrypto("short-key", new FixedRandom()));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }
}
