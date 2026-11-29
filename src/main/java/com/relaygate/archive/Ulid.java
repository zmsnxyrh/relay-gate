package com.relaygate.archive;

import java.security.SecureRandom;

/**
 * ULID 生成（实施方案 1.1：eventId 幂等键 = ES _id）。
 *
 * <p>26 字符 Crockford Base32：48bit 毫秒时间戳 + 80bit 随机（高 16bit 为同毫秒计数防碰撞）。
 * 字典序即时间序，天然适配 search_after 游标分页。归档为低频路径，synchronized 足够。</p>
 */
public final class Ulid {

    /** Crockford Base32 字母表（无 I/L/O/U） */
    private static final char[] ENCODING = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toCharArray();

    private static final SecureRandom RANDOM = new SecureRandom();

    /** 上次时间戳（时钟回拨防御：单调不退） */
    private static long lastTime;

    /** 80bit 随机数高 16bit（同毫秒内递增保证字典序单调） */
    private static int randomnessHigh;

    /** 80bit 随机数低 64bit */
    private static long randomnessLow;

    private Ulid() {
    }

    /** 生成 26 字符 ULID（单调：同毫秒 80bit 随机数整体 +1，字典序严格递增） */
    public static synchronized String next() {
        long time = System.currentTimeMillis();
        if (time < lastTime) {
            time = lastTime;
        }
        if (time != lastTime) {
            lastTime = time;
            // 每毫秒重置随机 80bit（高 16bit 计数位清零起算）
            randomnessHigh = (short) RANDOM.nextInt(0x10000);
            randomnessLow = RANDOM.nextLong();
        } else if (randomnessLow == -1L && randomnessHigh == 0xFFFF) {
            // 80bit 走满（同毫秒 2^80 条——不可达，防御：顺延 1ms）
            lastTime = time + 1;
            randomnessHigh = 0;
            randomnessLow = 0;
        } else {
            randomnessLow++;
            if (randomnessLow == 0) {   // 64bit 回绕进位
                randomnessHigh++;
            }
        }
        char[] chars = new char[26];
        long t = lastTime;
        for (int i = 9; i >= 0; i--) {
            chars[i] = ENCODING[(int) (t & 0x1F)];
            t >>>= 5;
        }
        // 80bit（high 16 || low 64）→ 16 组 5bit 高位在前
        int bitPos = 79;
        for (int i = 10; i < 26; i++) {
            int value = 0;
            for (int b = 0; b < 5; b++) {
                int bitIndex = bitPos - b;
                value = (value << 1) | bitAt(randomnessHigh, randomnessLow, bitIndex);
            }
            bitPos -= 5;
            chars[i] = ENCODING[value];
        }
        return new String(chars);
    }

    /** 80bit 数（high:16 || low:64）第 bitIndex 位（79=最高） */
    private static int bitAt(int high, long low, int bitIndex) {
        if (bitIndex >= 64) {
            return (high >>> (bitIndex - 64)) & 1;
        }
        return (int) (low >>> bitIndex) & 1;
    }
}
