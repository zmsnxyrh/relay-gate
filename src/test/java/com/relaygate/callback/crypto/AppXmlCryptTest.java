package com.relaygate.callback.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 自建应用 XML 包装单测：密文/签名向量来自 tools/crypto_vectors.py 独立计算。
 */
class AppXmlCryptTest {

    /** 官方文档示例 token */
    private static final String TOKEN = "QDG6eK";

    /** 官方文档示例 CorpID */
    private static final String CORP_ID = "wx5823bf96d3bd56c7";

    /** 官方文档示例 EncodingAESKey */
    private static final String AES_KEY = "jWmYm7qr5nMoAUwZRjGtBxmve3R3ZQi9siydaHCo8yQ";

    /** 向量时间戳（秒） */
    private static final String TS = "1600000000";

    /** 向量 nonce */
    private static final String NONCE = "nonce123";

    /** 明文向量（业务 XML） */
    private static final String PLAIN = "<xml><Content><![CDATA[hello]]></Content></xml>";

    /** 独立计算密文（receiveid=CorpID） */
    private static final String CIPHER =
            "mZ3Mjst6TI0SFeaJvz5F0TW9BBkHF8iQC3DPe5eKwK/WQyN0rjQkgnwUltVXEA+iGxLkEESfDklM2k84c9W1EnoFZ3RhfQeofq4mpElCH1Slv7QOdYSsEly7lrAl0VoM";

    /** 独立计算签名 */
    private static final String SIG = "9fa6ba73451dce41a2d2cdfe82deab6800d8990d";

    @Test
    @SuppressWarnings("unchecked")
    void decryptCallbackXmlRoundTripsIndependentVector() throws Exception {
        String callbackXml = "<xml><ToUserName><![CDATA[" + CORP_ID + "]]></ToUserName>"
                + "<Encrypt><![CDATA[" + CIPHER + "]]></Encrypt>"
                + "<AgentID><![CDATA[1000002]]></AgentID></xml>";
        AppXmlCrypt crypt = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        assertEquals(PLAIN, crypt.decryptCallbackXml(callbackXml, SIG, TS, NONCE));
    }

    @Test
    void decryptCallbackXmlRejectsWrongSignature() {
        String callbackXml = "<xml><Encrypt><![CDATA[" + CIPHER + "]]></Encrypt></xml>";
        AppXmlCrypt crypt = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.decryptCallbackXml(callbackXml, "0".repeat(40), TS, NONCE));
        assertEquals(ErrorCode.SIGN_VERIFY_FAILED, e.getErrorCode());
    }

    @Test
    void decryptCallbackXmlRejectsMissingEncrypt() {
        String callbackXml = "<xml><ToUserName><![CDATA[" + CORP_ID + "]]></ToUserName></xml>";
        AppXmlCrypt crypt = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.decryptCallbackXml(callbackXml, SIG, TS, NONCE));
        assertEquals(ErrorCode.BAD_REQUEST, e.getErrorCode());
    }

    @Test
    void decryptCallbackXmlRejectsWrongCorpId() {
        // 密文以另一 CorpID 作 receiveid，本实例（官方示例 CorpID）解密须拒绝
        AesCrypto other = new AesCrypto(AES_KEY, new FixedRandom());
        String wrongCipher = other.encrypt(PLAIN, "ww_other_corp");
        String wrongSig = SignatureUtil.sha1OfSorted(TOKEN, TS, NONCE, wrongCipher);
        String callbackXml = "<xml><Encrypt><![CDATA[" + wrongCipher + "]]></Encrypt></xml>";
        AppXmlCrypt crypt = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        RelayException e = assertThrows(RelayException.class,
                () -> crypt.decryptCallbackXml(callbackXml, wrongSig, TS, NONCE));
        assertEquals(ErrorCode.DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    void encryptReplyXmlMatchesProtocolAndRoundTrips() throws Exception {
        AppXmlCrypt sender = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        String replyPlain = "<xml><Content><![CDATA[ok]]></Content></xml>";
        String outerXml = sender.encryptReplyXml(replyPlain, TS, NONCE);

        // 外层四元素解析
        Map<String, Object> outer = new XmlMapper().readValue(outerXml, Map.class);
        String encrypt = String.valueOf(outer.get("Encrypt"));
        String msgSignature = String.valueOf(outer.get("MsgSignature"));
        assertEquals(TS, String.valueOf(outer.get("TimeStamp")));
        assertEquals(NONCE, String.valueOf(outer.get("Nonce")));
        assertTrue(SignatureUtil.verify(TOKEN, TS, NONCE, encrypt, msgSignature));

        // 交叉实例解密回环
        AppXmlCrypt verifier = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        assertEquals(replyPlain, verifier.decryptCallbackXml(outerXml, msgSignature, TS, NONCE));
    }

    @Test
    void verifyEchostrReturnsPlaintext() {
        AesCrypto aes = new AesCrypto(AES_KEY, new FixedRandom());
        String echostrCipher = aes.encrypt("echo-verify-plain", CORP_ID);
        String sig = SignatureUtil.sha1OfSorted(TOKEN, TS, NONCE, echostrCipher);
        AppXmlCrypt crypt = new AppXmlCrypt(TOKEN, CORP_ID, AES_KEY, new FixedRandom());
        assertEquals("echo-verify-plain", crypt.verifyEchostr(sig, TS, NONCE, echostrCipher));
    }
}
