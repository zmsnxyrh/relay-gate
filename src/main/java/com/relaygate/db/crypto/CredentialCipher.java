package com.relaygate.db.crypto;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

/**
 * 凭证应用侧 AES-GCM 加解密。
 *
 * <p>密文格式 {@code enc:v1:Base64(iv(12B) || cipher+tag(16B))}；种子 yaml 与 DB 行同构。
 * 无前缀的值视为明文直通（本地联调占位凭证；正式环境凭证一律密文）。
 * 主密钥（Base64 的 32 字节）仅经 RELAY_MASTER_KEY 环境变量注入，禁止进 git。</p>
 */
@Component
public class CredentialCipher {

    /** 密文版本前缀（v1 = AES-256-GCM） */
    static final String CIPHER_PREFIX = "enc:v1:";

    /** GCM 推荐 IV 长度（字节） */
    private static final int IV_LEN = 12;

    /** GCM 认证标签位数 */
    private static final int TAG_BITS = 128;

    /** 主密钥（null 表示未注入，仅明文直通可用） */
    private final SecretKeySpec masterKey;

    /** 随机源 */
    private final SecureRandom random = new SecureRandom();

    public CredentialCipher(@Value("${relay.master-key:}") String masterKeyBase64) {
        if (masterKeyBase64 == null || masterKeyBase64.isBlank()) {
            this.masterKey = null;
            return;
        }
        byte[] keyBytes;
        try {
            keyBytes = Base64.getDecoder().decode(masterKeyBase64.trim());
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED, "RELAY_MASTER_KEY 非法 Base64", e);
        }
        if (keyBytes.length != 32) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED,
                    "RELAY_MASTER_KEY 解码后必须 32 字节（AES-256），实际 " + keyBytes.length);
        }
        this.masterKey = new SecretKeySpec(keyBytes, "AES");
    }

    /**
     * 加密凭证明文为 {@code enc:v1:...} 密文。
     *
     * @param plain 凭证明文
     * @return 带版本前缀的密文
     * @throws RelayException CREDENTIAL_DECRYPT_FAILED：主密钥未注入
     */
    public String encrypt(String plain) {
        if (plain == null || plain.isEmpty()) {
            return plain;
        }
        requireMasterKey("加密");
        try {
            byte[] iv = new byte[IV_LEN];
            random.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, masterKey, new GCMParameterSpec(TAG_BITS, iv));
            byte[] cipherBytes = cipher.doFinal(plain.getBytes(StandardCharsets.UTF_8));
            byte[] out = new byte[IV_LEN + cipherBytes.length];
            System.arraycopy(iv, 0, out, 0, IV_LEN);
            System.arraycopy(cipherBytes, 0, out, IV_LEN, cipherBytes.length);
            return CIPHER_PREFIX + Base64.getEncoder().encodeToString(out);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED, "凭证加密失败", e);
        }
    }

    /**
     * 已是密文（带前缀）原样返回，否则加密——admin 写入路径用。
     */
    public String encryptIfPlain(String value) {
        if (value == null || value.isEmpty() || value.startsWith(CIPHER_PREFIX)) {
            return value;
        }
        return encrypt(value);
    }

    /**
     * 解密存储值：带前缀走 AES-GCM 解密；否则明文直通（本地联调）。
     *
     * @param stored 存储值（密文或明文）
     * @return 凭证明文
     * @throws RelayException CREDENTIAL_DECRYPT_FAILED：主密钥缺失/密文损坏
     */
    public String decrypt(String stored) {
        if (stored == null || stored.isEmpty() || !stored.startsWith(CIPHER_PREFIX)) {
            return stored;
        }
        requireMasterKey("解密");
        byte[] in;
        try {
            in = Base64.getDecoder().decode(stored.substring(CIPHER_PREFIX.length()));
        } catch (IllegalArgumentException e) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED, "凭证密文非法 Base64", e);
        }
        if (in.length <= IV_LEN) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED, "凭证密文长度非法");
        }
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, masterKey,
                    new GCMParameterSpec(TAG_BITS, Arrays.copyOf(in, IV_LEN)));
            byte[] plain = cipher.doFinal(in, IV_LEN, in.length - IV_LEN);
            return new String(plain, StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED, "凭证解密失败", e);
        }
    }

    private void requireMasterKey(String action) {
        if (masterKey == null) {
            throw new RelayException(ErrorCode.CREDENTIAL_DECRYPT_FAILED,
                    "RELAY_MASTER_KEY 未注入，无法" + action + "带前缀凭证");
        }
    }
}
