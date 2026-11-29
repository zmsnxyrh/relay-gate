package com.relaygate.callback.crypto;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 智能机器人 JSON 包装单测：密文/签名向量来自 tools/crypto_vectors.py 独立计算。
 */
class SmartBotCryptTest {

    /** 官方文档示例 token */
    private static final String TOKEN = "QDG6eK";

    /** 官方文档示例 EncodingAESKey */
    private static final String AES_KEY = "jWmYm7qr5nMoAUwZRjGtBxmve3R3ZQi9siydaHCo8yQ";

    /** 官方文档示例 CorpID（智能机器人不参与，仅用于构造非法 receiveid 向量） */
    private static final String CORP_ID = "wx5823bf96d3bd56c7";

    /** 向量时间戳（秒） */
    private static final String TS = "1600000000";

    /** 向量 nonce */
    private static final String NONCE = "nonce123";

    /** 明文向量 */
    private static final String PLAIN = "{\"msgtype\":\"text\",\"text\":{\"content\":\"hello relay\"}}";

    /** 独立计算密文（receiveid 空串） */
    private static final String CIPHER =
            "mZ3Mjst6TI0SFeaJvz5F0ch5YJlsvVPa5vnvHD9PsEk5+ivJ1JqgdYvAm8bkEfA5Tgh5S3i/XXrv4xKZCa7WI+L2toXdewJuQg5Vnj1kBl8vOm0UaMRqlDar60x6A9bv";

    /** 独立计算签名 */
    private static final String SIG = "e8cfdc502ef6de66c63ad0b46408d58f7b7983f6";

    @Test
    void decryptCallbackRoundTripsIndependentVector() {
        SmartBotCrypt crypt = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        assertEquals(PLAIN, crypt.decryptCallback(CIPHER, SIG, TS, NONCE));
    }

    @Test
    void decryptCallbackRejectsWrongSignature() {
        SmartBotCrypt crypt = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.decryptCallback(CIPHER, "0".repeat(40), TS, NONCE));
        assertEquals(ErrorCode.SIGN_VERIFY_FAILED, e.getErrorCode());
    }

    @Test
    void decryptCallbackRejectsCipherFromAppReceiveid() {
        // 用 CorpID 作 receiveid 加密的密文不符合智能机器人协议（receiveid 应为空串）
        AesCrypto appAes = new AesCrypto(AES_KEY, new FixedRandom());
        String wrongCipher = appAes.encrypt(PLAIN, CORP_ID);
        String wrongSig = SignatureUtil.sha1OfSorted(TOKEN, TS, NONCE, wrongCipher);
        SmartBotCrypt crypt = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.decryptCallback(wrongCipher, wrongSig, TS, NONCE));
        assertEquals(ErrorCode.DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    void encryptReplyEnvelopeMatchesProtocol() throws Exception {
        SmartBotCrypt sender = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        String replyPlain = "{\"stream\":{\"id\":\"m-123\",\"finish\":false}}";
        String envelopeJson = sender.encryptReply(replyPlain, TS, NONCE);

        JsonNode envelope = new ObjectMapper().readTree(envelopeJson);
        // 被动回复字段口径：msgsignature（非 msg_signature）/ encrypt / timestamp / nonce
        String encrypt = envelope.get("encrypt").asText();
        String msgsignature = envelope.get("msgsignature").asText();
        assertEquals(TS, envelope.get("timestamp").asText());
        assertEquals(NONCE, envelope.get("nonce").asText());
        assertTrue(SignatureUtil.verify(TOKEN, TS, NONCE, encrypt, msgsignature));

        // 交叉实例解密（模拟企微侧解密回环）
        SmartBotCrypt verifier = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        assertEquals(replyPlain, verifier.decryptCallback(encrypt, msgsignature, TS, NONCE));
    }

    @Test
    void verifyEchostrReturnsPlaintext() {
        AesCrypto aes = new AesCrypto(AES_KEY, new FixedRandom());
        String echostrCipher = aes.encrypt("echo-verify-plain", "");
        String sig = SignatureUtil.sha1OfSorted(TOKEN, TS, NONCE, echostrCipher);
        SmartBotCrypt crypt = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        assertEquals("echo-verify-plain", crypt.verifyEchostr(sig, TS, NONCE, echostrCipher));
    }

    @Test
    void verifyEchostrRejectsBadSignature() {
        SmartBotCrypt crypt = new SmartBotCrypt(TOKEN, AES_KEY, new FixedRandom());
        AesCrypto aes = new AesCrypto(AES_KEY, new FixedRandom());
        String echostrCipher = aes.encrypt("echo-verify-plain", "");
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.verifyEchostr("0".repeat(40), TS, NONCE, echostrCipher));
        assertEquals(ErrorCode.SIGN_VERIFY_FAILED, e.getErrorCode());
    }
}
