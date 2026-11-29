package com.relaygate.longconn;

import com.relaygate.audit.AuditAction;
import com.relaygate.audit.AuditEvent;
import com.relaygate.audit.AuditLogger;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 流式帧逐帧出站审计：网关实际发给企微的每一帧
 * {@code aibot_respond_msg(msgtype=stream)} 落一条 {@code ws_stream_frame} 审计事件
 * （jsonl → Promtail → Loki，~30d 可查）——应用日志在 Pod stdout 不可达、metrics 只有计数无明细，
 * 本事件是帧序列还原（拍数/每帧字节/位点链/ack 耗时）与「群内显示 vs 网关发出」逐帧对照的唯一可靠通道，
 * 亦是 E5 语义定谳（替换 vs 追加）与 E1-E4 长度×Markdown 矩阵实验的共同基础设施。
 *
 * <p><b>覆盖面</b>：全部流式帧出站点——first（入站占位气泡）、refresh（节流刷新）、
 * finish/force_finish/cap_finish（推送侧收尾）、busy（降级繁忙终帧）、send_finish（send 通道
 * 对同一气泡流的终帧定稿——与 refresh 帧可能交叠，乱码排查须可见）。text 型 respond 帧不在内
 * （send/push_fail 审计已覆盖其结果）。仅记录实际发起的出站：注册表未命中/未持连等未发出帧的
 * 路径不产生事件（另有 WARN/重试审计）。</p>
 *
 * <p><b>字段口径</b>：deltaBytes=本帧 content 的 UTF-8 字节数（不是字符数——乱码对照按字节；
 * 替换语义下即本拍推送的缓冲全量字节数）；sentBefore→sentAfter=本帧 ack 前后推送位点
 * ；ack ok/fail+ackMs
 * （发出→平台 ack 回执耗时）；droppedBytes&gt;0=全量超单帧上限截前 20KB 丢弃的尾段字节数
 * （cap_finish/force_finish 已知限制）。</p>
 */
@Component
@RequiredArgsConstructor
public class StreamFrameAudit {

    /** 帧类型码值：入站占位首帧（空内容，挂「思考中」气泡） */
    public static final String TYPE_FIRST = "first";

    /** 帧类型码值：节流刷新帧（增量片段，finish=false） */
    public static final String TYPE_REFRESH = "refresh";

    /** 帧类型码值：正常收尾终帧（尾片，finish=true） */
    public static final String TYPE_FINISH = "finish";

    /** 帧类型码值：10min 会话硬限强制收尾（截尾终帧） */
    public static final String TYPE_FORCE_FINISH = "force_finish";

    /** 帧类型码值：单帧增量超官方上限截尾强制收尾 */
    public static final String TYPE_CAP_FINISH = "cap_finish";

    /** 帧类型码值：降级繁忙终帧 */
    public static final String TYPE_BUSY = "busy";

    /** 帧类型码值：send 通道流式终帧（全文一次送达） */
    public static final String TYPE_SEND_FINISH = "send_finish";

    private final AuditLogger auditLogger;

    /**
     * 记一帧实际出站（ack 回执后调用；一帧一事件）。
     *
     * @param botKey      所属 bot
     * @param messageId   投递ID（=气泡流 id）
     * @param reqId       入站帧 req_id（透传，帧寻址键）
     * @param type        帧类型（本类 TYPE_* 常量）
     * @param deltaBytes  本帧 content UTF-8 字节数
     * @param sentBefore  ack 前会话已送字节位点（null=该帧型无位点语义）
     * @param sentAfter   ack 后会话已送字节位点（失败不推进=同 sentBefore；null 同上）
     * @param ok          平台 ack 是否成功
     * @param ackMillis   发出→ack 回执耗时（毫秒）
     * @param err         失败详情（成功传 null；{@link #errText} 生成）
     * @param droppedBytes 截尾丢弃的增量头字节数（0=未截断）
     */
    public void record(String botKey, String messageId, String reqId, String type,
                       int deltaBytes, Long sentBefore, Long sentAfter,
                       boolean ok, long ackMillis, String err, int droppedBytes) {
        Map<String, String> ctx = new LinkedHashMap<>();
        ctx.put("type", type);
        ctx.put("reqId", String.valueOf(reqId));
        ctx.put("deltaBytes", String.valueOf(deltaBytes));
        if (sentBefore != null && sentAfter != null) {
            ctx.put("sentBefore", String.valueOf(sentBefore));
            ctx.put("sentAfter", String.valueOf(sentAfter));
        }
        ctx.put("ackMs", String.valueOf(Math.max(0, ackMillis)));
        if (droppedBytes > 0) {
            ctx.put("droppedBytes", String.valueOf(droppedBytes));
        }
        if (!ok && err != null) {
            ctx.put("err", err);
        }
        auditLogger.log(AuditEvent.builder()
                .action(AuditAction.WS_STREAM_FRAME.getCode())
                .result(ok ? "ok" : "fail")
                .botKey(botKey)
                .messageId(messageId)
                .context(ctx)
                .build());
    }

    /** 失败详情文案 */
    static String errText(WsFrame.Ack ack, Throwable err) {
        if (err != null) {
            return "exception:" + String.valueOf(err.getMessage());
        }
        if (ack == null) {
            return "no_ack";
        }
        return "errcode=" + ack.errcode() + ":" + String.valueOf(ack.errmsg());
    }

    /** UTF-8 字节数（帧体量口径统一按字节） */
    static int utf8Length(String content) {
        return content == null ? 0 : content.getBytes(StandardCharsets.UTF_8).length;
    }
}
