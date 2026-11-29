package com.relaygate.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * 审计日志：全量事件单行 JSON 写 logback 独立 appender（AUDIT logger → data/audit/*.jsonl）。
 *
 * <p>脱敏开关 relay.audit.mask-content（默认开）：context 中消息内容键值打码，保留前缀便于核对体量。</p>
 */
@Slf4j
@Component
public class AuditLogger {

    /** 独立 logback logger 名（logback-spring.xml 中配置独立滚动 appender） */
    static final String LOGGER_NAME = "AUDIT";

    /** 需要脱敏的 context 键（禁魔法值：集中声明） */
    private static final Set<String> MASKED_KEYS = Set.of("msg_content", "push_content", "send_content");

    /** 脱敏后保留前缀长度 */
    private static final int MASK_KEEP_PREFIX = 8;

    /** 脱敏提示符 */
    private static final String MASK_SUFFIX = "***masked***";

    /** Jackson 共享实例 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 独立 appender logger */
    private final org.slf4j.Logger auditLog = org.slf4j.LoggerFactory.getLogger(LOGGER_NAME);

    /** 是否脱敏消息内容 */
    private final boolean maskContent;

    public AuditLogger(@Value("${relay.audit.mask-content:true}") boolean maskContent) {
        this.maskContent = maskContent;
    }

    /**
     * 写审计事件（自动补 ts/traceId；写失败仅告警不影响主流程——审计不可阻塞投递）。
     *
     * @param event 事件（action 必填）
     */
    public void log(AuditEvent event) {
        if (event == null || event.getAction() == null) {
            return;
        }
        try {
            AuditEvent enriched = event.toBuilder()
                    .ts(System.currentTimeMillis())
                    .traceId(event.getTraceId() != null ? event.getTraceId() : MDC.get("traceId"))
                    .context(maskIfNeeded(event.getContext()))
                    .build();
            auditLog.info(MAPPER.writeValueAsString(enriched));
        } catch (Exception e) {
            // 审计写失败不阻塞主链路（文件兜底在 Loki 之前；此处错误日志供告警规则抓审计异常）
            log.error("审计事件序列化失败 action={} botKey={} msgId={}",
                    event.getAction(), event.getBotKey(), event.getMsgId(), e);
        }
    }

    /** context 脱敏（开关关闭则原样返回 null/原 map） */
    private Map<String, String> maskIfNeeded(Map<String, String> context) {
        if (context == null || context.isEmpty() || !maskContent) {
            return context;
        }
        Map<String, String> masked = new LinkedHashMap<>(context);
        for (Map.Entry<String, String> entry : masked.entrySet()) {
            if (MASKED_KEYS.contains(entry.getKey()) && entry.getValue() != null) {
                String val = entry.getValue();
                masked.put(entry.getKey(),
                        val.substring(0, Math.min(MASK_KEEP_PREFIX, val.length())) + MASK_SUFFIX);
            }
        }
        return masked;
    }
}
