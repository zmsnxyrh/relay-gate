package com.relaygate.longconn;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * 长连接统一帧（协议事实 2026-11-17 官方文档核实）：
 * {@code {"cmd":..., "headers":{"req_id":...}, "body":..., "errcode":..., "errmsg":...}}。
 *
 * <p>请求帧（开发者→企微）带 cmd；响应帧（企微→开发者）带 errcode、透传 req_id；
 * 回调帧（企微→开发者）带 cmd 且无 errcode。errcode 非空即响应帧（ack）。</p>
 */
public record WsFrame(

        /** 命令类型（aibot_subscribe/ping/aibot_msg_callback/aibot_event_callback/...；响应帧为 null） */
        String cmd,

        /** 请求唯一标识（headers.req_id；回复消息时须透传回调的 req_id） */
        String reqId,

        /** 消息体（回调/请求可空） */
        JsonNode body,

        /** 响应帧错误码（0 成功；请求/回调帧为 null） */
        Integer errcode,

        /** 响应帧错误信息 */
        String errmsg
) {

    /** 是否响应帧（ack） */
    public boolean isAck() {
        return errcode != null;
    }

    /**
     * 出站指令的平台确认结果。
     */
    public record Ack(int errcode, String errmsg) {

        /** 平台确认成功（凭据消耗点判定依据） */
        public boolean ok() {
            return errcode == 0;
        }

        static Ack of(WsFrame frame) {
            return new Ack(frame.errcode() == null ? -1 : frame.errcode(), frame.errmsg());
        }
    }
}
