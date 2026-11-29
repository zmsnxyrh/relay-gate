package com.relaygate.db.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.junit.jupiter.api.Test;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 凭证 AES-GCM 加解密单测（往返/直通/防篡改/主密钥缺失）。
 */
class CredentialCipherTest {

    /** 测试主密钥（32 字节随机，Base64） */
    private static final String MASTER_KEY = Base64.getEncoder()
            .encodeToString(new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
                    17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32});

    @Test
    void encryptDecryptRoundTrip() {
        CredentialCipher cipher = new CredentialCipher(MASTER_KEY);
        String stored = cipher.encrypt("my-secret-token");
        assertTrue(stored.startsWith("enc:v1:"));
        assertNotEquals("my-secret-token", stored);
        assertEquals("my-secret-token", cipher.decrypt(stored));
    }

    @Test
    void encryptProducesDifferentCiphertextEachTime() {
        // 随机 IV：同明文两次加密密文不同
        CredentialCipher cipher = new CredentialCipher(MASTER_KEY);
        assertNotEquals(cipher.encrypt("same"), cipher.encrypt("same"));
    }

    @Test
    void decryptPassesThroughPlaintext() {
        // 无前缀值直通（本地联调占位凭证）
        CredentialCipher cipher = new CredentialCipher(MASTER_KEY);
        assertEquals("plain-demo-token", cipher.decrypt("plain-demo-token"));
        assertEquals(null, cipher.decrypt(null));
        assertEquals("", cipher.decrypt(""));
    }

    @Test
    void decryptRejectsWrongMasterKey() {
        CredentialCipher encryptor = new CredentialCipher(MASTER_KEY);
        CredentialCipher decryptor = new CredentialCipher(Base64.getEncoder()
                .encodeToString(new byte[32]));
        String stored = encryptor.encrypt("my-secret-token");
        RelayException e = assertThrows(RelayException.class, () -> decryptor.decrypt(stored));
        assertEquals(ErrorCode.CREDENTIAL_DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    void decryptRejectsTamperedCiphertext() {
        CredentialCipher cipher = new CredentialCipher(MASTER_KEY);
        String stored = cipher.encrypt("my-secret-token");
        String body = stored.substring(CredentialCipher.CIPHER_PREFIX.length());
        byte[] raw = Base64.getDecoder().decode(body);
        raw[raw.length - 1] ^= 0x01;
        String tampered = CredentialCipher.CIPHER_PREFIX + Base64.getEncoder().encodeToString(raw);
        RelayException e = assertThrows(RelayException.class, () -> cipher.decrypt(tampered));
        assertEquals(ErrorCode.CREDENTIAL_DECRYPT_FAILED, e.getErrorCode());
    }

    @Test
    void missingMasterKeyFailsPrefixedOpsButPassesThrough() {
        CredentialCipher cipher = new CredentialCipher("");
        assertEquals("plain", cipher.decrypt("plain"));
        RelayException enc = assertThrows(RelayException.class, () -> cipher.encrypt("x"));
        assertEquals(ErrorCode.CREDENTIAL_DECRYPT_FAILED, enc.getErrorCode());
        RelayException dec = assertThrows(RelayException.class,
                () -> cipher.decrypt("enc:v1:AAAA"));
        assertEquals(ErrorCode.CREDENTIAL_DECRYPT_FAILED, dec.getErrorCode());
    }

    @Test
    void constructorRejectsBadMasterKey() {
        assertThrows(RelayException.class, () -> new CredentialCipher("not-base64!!"));
        // 解码后非 32 字节
        assertThrows(RelayException.class, () -> new CredentialCipher(Base64.getEncoder().encodeToString(new byte[16])));
    }
}
