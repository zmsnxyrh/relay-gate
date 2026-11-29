package com.relaygate.callback.crypto;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SHA1 验签原语单测：向量由 tools/crypto_vectors.py（Python+openssl）独立计算交叉验证。
 */
class SignatureUtilTest {

    /** 官方文档示例 token */
    private static final String TOKEN = "QDG6eK";

    /** 向量时间戳（秒） */
    private static final String TIMESTAMP = "1600000000";

    /** 向量 nonce */
    private static final String NONCE = "nonce123";

    /** 向量密文（Base64） */
    private static final String CIPHER = "Rbn8hM2LHhWrdof3Q4UWwM5hYGeLbW9iRr7bKgeWZzCw==";

    /** Python hashlib.sha1(字典序拼接) 独立计算结果 */
    private static final String EXPECTED_SIG = "bdad38ef77647a2bd36a09f3bdede9a8b7b9ad81";

    @Test
    void sha1OfSortedMatchesIndependentVector() {
        assertEquals(EXPECTED_SIG, SignatureUtil.sha1OfSorted(TOKEN, TIMESTAMP, NONCE, CIPHER));
    }

    @Test
    void sha1OfSortedIsOrderInsensitive() {
        // 参与方传参顺序打乱，排序后结果一致
        assertEquals(EXPECTED_SIG, SignatureUtil.sha1OfSorted(NONCE, CIPHER, TOKEN, TIMESTAMP));
        assertEquals(EXPECTED_SIG, SignatureUtil.sha1OfSorted(CIPHER, NONCE, TIMESTAMP, TOKEN));
    }

    @Test
    void sha1KnownVectorAbc() {
        // RFC 3174 公知向量：SHA1("abc")
        assertEquals("a9993e364706816aba3e25717850c26c9cd0d89d", SignatureUtil.sha1OfSorted("abc"));
    }

    @Test
    void verifyAcceptsCorrectSignature() {
        assertTrue(SignatureUtil.verify(TOKEN, TIMESTAMP, NONCE, CIPHER, EXPECTED_SIG));
    }

    @Test
    void verifyAcceptsUppercaseSignature() {
        assertTrue(SignatureUtil.verify(TOKEN, TIMESTAMP, NONCE, CIPHER, EXPECTED_SIG.toUpperCase()));
    }

    @Test
    void verifyRejectsWrongSignature() {
        assertFalse(SignatureUtil.verify(TOKEN, TIMESTAMP, NONCE, CIPHER,
                "0000000000000000000000000000000000000000"));
    }

    @Test
    void verifyRejectsBlankParts() {
        assertFalse(SignatureUtil.verify(null, TIMESTAMP, NONCE, CIPHER, EXPECTED_SIG));
        assertFalse(SignatureUtil.verify(TOKEN, "", NONCE, CIPHER, EXPECTED_SIG));
        assertFalse(SignatureUtil.verify(TOKEN, TIMESTAMP, NONCE, CIPHER, null));
    }

    @Test
    void verifyRejectsSignatureOfDifferentCipher() {
        // 同参数但密文不同（防拼接混淆）
        String otherCipher = CIPHER.substring(0, CIPHER.length() - 2) + "AA";
        assertFalse(SignatureUtil.verify(TOKEN, TIMESTAMP, NONCE, otherCipher, EXPECTED_SIG));
    }
}
