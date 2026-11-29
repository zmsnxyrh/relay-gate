package com.relaygate.callback.crypto;

import java.security.SecureRandom;

/**
 * 确定性随机源：nextBytes 填充 0x00,0x01,...,0xFF 循环，使密文可复现（单测向量用）。
 */
public class FixedRandom extends SecureRandom {

    @Override
    public void nextBytes(byte[] bytes) {
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i & 0xFF);
        }
    }
}
