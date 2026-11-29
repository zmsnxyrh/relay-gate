package com.relaygate.callback.crypto;

import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;

import java.security.SecureRandom;
import java.util.Map;

/**
 * 自建应用（XML 回调）加解密包装。
 *
 * <p>已核实口径：解密校验 receiveid == CorpID；被动回复为 XML 外层
 * （Encrypt/MsgSignature/TimeStamp/Nonce 四元素）。</p>
 */
public class AppXmlCrypt {

    /** 回调 XML 中承载密文的元素名 */
    private static final String ELEMENT_ENCRYPT = "Encrypt";

    private final String token;
    private final String corpId;
    private final AesCrypto aes;
    private final XmlMapper xmlMapper = new XmlMapper();

    /**
     * @param token          验签 token（应用凭证）
     * @param corpId         企业 CorpID（receiveid 校验）
     * @param encodingAesKey 43 位 EncodingAESKey
     * @param random         随机源（可注入）
     */
    public AppXmlCrypt(String token, String corpId, String encodingAesKey, SecureRandom random) {
        this.token = token;
        this.corpId = corpId;
        this.aes = new AesCrypto(encodingAesKey, random);
    }

    /**
     * 校验并解密回调 XML。
     *
     * @param callbackXml   回调 XML 全文（含 Encrypt 元素）
     * @param msgSignature  回调 URL 参数 msg_signature
     * @param timestamp     回调 URL 参数 timestamp
     * @param nonce         回调 URL 参数 nonce
     * @return 解密后的明文 XML（业务节点）
     * @throws RelayException SIGN_VERIFY_FAILED / DECRYPT_FAILED / BAD_REQUEST
     */
    @SuppressWarnings("unchecked")
    public String decryptCallbackXml(String callbackXml, String msgSignature, String timestamp, String nonce) {
        String encrypt = extractEncrypt(callbackXml);
        if (!SignatureUtil.verify(token, timestamp, nonce, encrypt, msgSignature)) {
            throw new RelayException(ErrorCode.SIGN_VERIFY_FAILED, "自建应用回调验签失败");
        }
        return aes.decrypt(encrypt, corpId);
    }

    /**
     * GET echostr URL 验证：验签 + 解密，返回明文。
     */
    public String verifyEchostr(String msgSignature, String timestamp, String nonce, String echostr) {
        if (!SignatureUtil.verify(token, timestamp, nonce, echostr, msgSignature)) {
            throw new RelayException(ErrorCode.SIGN_VERIFY_FAILED, "自建应用 echostr 验签失败");
        }
        return aes.decrypt(echostr, corpId);
    }

    /**
     * 加密被动回复为外层 XML。
     *
     * @param plainXml 回复明文 XML
     * @param timestamp 秒级时间戳
     * @param nonce     nonce
     * @return 外层 XML：Encrypt/MsgSignature/TimeStamp/Nonce
     */
    public String encryptReplyXml(String plainXml, String timestamp, String nonce) {
        String encrypt = aes.encrypt(plainXml, corpId);
        String msgSignature = SignatureUtil.sha1OfSorted(token, timestamp, nonce, encrypt);
        return "<xml>"
                + "<Encrypt><![CDATA[" + encrypt + "]]></Encrypt>"
                + "<MsgSignature><![CDATA[" + msgSignature + "]]></MsgSignature>"
                + "<TimeStamp>" + timestamp + "</TimeStamp>"
                + "<Nonce><![CDATA[" + nonce + "]]></Nonce>"
                + "</xml>";
    }

    /** 解析回调 XML 提取 Encrypt 元素文本 */
    private String extractEncrypt(String callbackXml) {
        try {
            Map<String, Object> fields = xmlMapper.readValue(callbackXml, Map.class);
            Object encrypt = fields.get(ELEMENT_ENCRYPT);
            if (encrypt == null || String.valueOf(encrypt).isBlank()) {
                throw new RelayException(ErrorCode.BAD_REQUEST, "回调 XML 缺少 Encrypt 元素");
            }
            return String.valueOf(encrypt);
        } catch (RelayException e) {
            throw e;
        } catch (Exception e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "回调 XML 解析失败", e);
        }
    }
}
