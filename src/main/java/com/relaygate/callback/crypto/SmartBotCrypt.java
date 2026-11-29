package com.relaygate.callback.crypto;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;

import java.security.SecureRandom;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 智能机器人（JSON 回调）加解密包装。
 *
 * <p>已核实口径：receiveid 传空字符串；被动回复密文 JSON 字段名为 msgsignature（非 msg_signature），
 * nonce 复用回调 URL 的 nonce，timestamp 秒级。回复外层其余字段（如 code）官方文档存在口径更新可能，
 * 集中在本类 {@link #encryptReply} 一处，调整不影响其他代码。</p>
 */
public class SmartBotCrypt {

    /** 智能机器人 receiveid 固定为空字符串 */
    private static final String RECEIVE_ID = "";

    private final String token;
    private final AesCrypto aes;
    private final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * @param token          验签 token（bot 凭证）
     * @param encodingAesKey 43 位 EncodingAESKey
     * @param random         随机源（可注入）
     */
    public SmartBotCrypt(String token, String encodingAesKey, SecureRandom random) {
        this.token = token;
        this.aes = new AesCrypto(encodingAesKey, random);
    }

    /**
     * 校验并解密回调密文。
     *
     * @param encrypt      密文（Base64）
     * @param msgsignature 回调 URL 参数签名
     * @param timestamp    回调 URL 参数时间戳
     * @param nonce        回调 URL 参数 nonce
     * @return 明文 JSON 字符串
     * @throws RelayException SIGN_VERIFY_FAILED / DECRYPT_FAILED
     */
    public String decryptCallback(String encrypt, String msgsignature, String timestamp, String nonce) {
        if (!SignatureUtil.verify(token, timestamp, nonce, encrypt, msgsignature)) {
            throw new RelayException(ErrorCode.SIGN_VERIFY_FAILED, "智能机器人回调验签失败");
        }
        return aes.decrypt(encrypt, RECEIVE_ID);
    }

    /**
     * GET echostr URL 验证：验签 + 解密 echostr，返回明文（须 1 秒内应答原文）。
     *
     * @param msgSignature URL 参数 msg_signature
     * @param timestamp    URL 参数 timestamp
     * @param nonce        URL 参数 nonce
     * @param echostr      URL 参数 echostr（Base64 密文）
     * @return 解密后的明文
     */
    public String verifyEchostr(String msgSignature, String timestamp, String nonce, String echostr) {
        if (!SignatureUtil.verify(token, timestamp, nonce, echostr, msgSignature)) {
            throw new RelayException(ErrorCode.SIGN_VERIFY_FAILED, "智能机器人 echostr 验签失败");
        }
        return aes.decrypt(echostr, RECEIVE_ID);
    }

    /**
     * 加密被动回复（含流式占位/增量应答）。
     *
     * @param plainJson 回复明文 JSON
     * @param timestamp 秒级时间戳（复用回调的）
     * @param nonce     复用回调 URL 的 nonce
     * @return 外层 JSON 字符串：{msgsignature, encrypt, timestamp, nonce}
     */
    public String encryptReply(String plainJson, String timestamp, String nonce) {
        String encrypt = aes.encrypt(plainJson, RECEIVE_ID);
        String msgsignature = SignatureUtil.sha1OfSorted(token, timestamp, nonce, encrypt);
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("msgsignature", msgsignature);
        envelope.put("encrypt", encrypt);
        envelope.put("timestamp", timestamp);
        envelope.put("nonce", nonce);
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.INTERNAL_ERROR, "智能机器人回复序列化失败", e);
        }
    }
}
