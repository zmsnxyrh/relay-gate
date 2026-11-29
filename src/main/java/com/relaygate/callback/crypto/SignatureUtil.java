package com.relaygate.callback.crypto;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;

/**
 * 企微回调验签原语：SHA1(字典序升序拼接(token, timestamp, nonce, encrypt))。
 */
public final class SignatureUtil {

    private SignatureUtil() {
    }

    /**
     * 计算签名：参与方按字典序升序排序后直接拼接，取 SHA1 十六进制（小写）。
     *
     * @param parts 参与签名的各字段（token/timestamp/nonce/密文等）
     * @return 40 位小写十六进制签名
     */
    public static String sha1OfSorted(String... parts) {
        String[] sorted = parts.clone();
        Arrays.sort(sorted);
        StringBuilder sb = new StringBuilder();
        for (String p : sorted) {
            sb.append(p);
        }
        return sha1Hex(sb.toString());
    }

    /**
     * 验签（常量时间比较，防时序侧信道）。
     *
     * @param token        bot 验签 token
     * @param timestamp    回调时间戳（秒）
     * @param nonce        回调 nonce
     * @param encrypt      密文（Base64 字符串原样参与）
     * @param msgSignature 企微传来的签名
     * @return 任一入参为 null/空或签名不符返回 false
     */
    public static boolean verify(String token, String timestamp, String nonce, String encrypt, String msgSignature) {
        if (isBlank(token) || isBlank(timestamp) || isBlank(nonce) || isBlank(encrypt) || isBlank(msgSignature)) {
            return false;
        }
        String expected = sha1OfSorted(token, timestamp, nonce, encrypt);
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.US_ASCII),
                msgSignature.trim().toLowerCase().getBytes(StandardCharsets.US_ASCII));
    }

    /** SHA1 摘要 → 40 位小写十六进制 */
    private static String sha1Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-1");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JVM 缺少 SHA-1 实现", e);
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
