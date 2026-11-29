package com.relaygate.callback.normalize;

import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.config.BotRuntimeConfig;
import com.relaygate.config.BotType;
import com.relaygate.core.model.TsSource;
import com.relaygate.core.model.UnifiedMessage;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 自建应用（XML）归一化：标准企微 XML 字段 → UnifiedMessage。
 * 字段：MsgType/Content/MsgId/FromUserName/CreateTime（重排基准）/ChatId（appchat 群聊）；
 * 自建应用无 response_url（回复走 push 通道）。
 */
@Component
public class AppXmlNormalizer {

    /** XML 解析器 */
    private static final XmlMapper XML_MAPPER = new XmlMapper();

    /**
     * 归一化明文回调 XML。
     *
     * @param plainXml 解密后的业务 XML
     * @param bot      所属 bot
     * @return 统一消息（messageId/seq 由管道与投递侧回填）
     * @throws RelayException BAD_REQUEST：XML 解析失败/缺 MsgType
     */
    public UnifiedMessage normalize(String plainXml, BotRuntimeConfig bot) {
        Map<String, Object> fields = parse(plainXml);
        String msgType = str(fields, "MsgType");
        if (msgType == null || msgType.isBlank()) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "自建应用回调缺 MsgType");
        }
        // ts 与 tsSource 同源判定：CreateTime「提取且解析成功」→ wecom；缺失/不可解析走入站时刻兜底 → relay_ingest
        Long createTime = parseCreateTime(str(fields, "CreateTime"));
        boolean fromWecom = createTime != null;
        long ts = fromWecom ? createTime : System.currentTimeMillis() / 1000;
        return new UnifiedMessage(
                bot.botKey(),
                BotType.APP,
                str(fields, "ToUserName") == null ? bot.corpId() : str(fields, "ToUserName"),
                orEmpty(str(fields, "ChatId")),
                orEmpty(str(fields, "FromUserName")),
                msgType,
                orEmpty(str(fields, "Content")),
                str(fields, "MsgId"),
                null,
                null,
                null,
                null,
                plainXml,
                ts,
                fromWecom ? TsSource.WECOM : TsSource.RELAY_INGEST);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(String plainXml) {
        try {
            return XML_MAPPER.readValue(plainXml, Map.class);
        } catch (Exception e) {
            throw new RelayException(ErrorCode.BAD_REQUEST, "自建应用回调 XML 解析失败", e);
        }
    }

    /**
     * 解析 CreateTime（秒）。字段缺失或不可解析（如 "abc"）返回 null，
     * 由调用方同源判定兜底入站时刻——勿只判字段存在：存在但不可解析的 ts 实为入站时刻，误标 wecom 即说谎。
     */
    private static Long parseCreateTime(String createTime) {
        if (createTime == null) {
            return null;
        }
        try {
            return Long.parseLong(createTime.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String str(Map<String, Object> fields, String key) {
        Object v = fields.get(key);
        return v == null ? null : String.valueOf(v);
    }

    private static String orEmpty(String s) {
        return s == null ? "" : s;
    }
}
