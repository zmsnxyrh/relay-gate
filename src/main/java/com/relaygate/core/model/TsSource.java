package com.relaygate.core.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

/**
 * ts 来源标签：投递体逐条自证 ts 归属，下游打卡类时间判定无需再猜。
 * 严禁业务代码写裸字符串赋值，一律引用本枚举。
 */
public enum TsSource {

    /** ts 取自协议创建时间字段（app 回调 XML CreateTime 提取且解析成功） */
    WECOM("wecom"),

    /** ts=relay 首次成功入站时刻（智能机器人恒为此值——协议无时间字段，实抓包定谳；app CreateTime 缺失/不可解析防御路径同） */
    RELAY_INGEST("relay_ingest");

    /** 投递 JSON 线上码值（恒小写、大小写敏感） */
    private final String wire;

    TsSource(String wire) {
        this.wire = wire;
    }

    /** 序列化为线上码值（小写） */
    @JsonValue
    public String getWire() {
        return wire;
    }

    /**
     * 由线上码值解析。
     *
     * @param wire 线上码值（wecom/relay_ingest；null 返回 null，交由 record 兜底归一）
     * @return 对应枚举
     * @throws IllegalArgumentException 码值未知（数据损坏 fail-fast）
     */
    @JsonCreator
    public static TsSource fromWire(String wire) {
        if (wire == null) {
            return null;
        }
        for (TsSource t : values()) {
            if (t.wire.equals(wire)) {
                return t;
            }
        }
        throw new IllegalArgumentException("未知 tsSource 码值: " + wire);
    }
}
