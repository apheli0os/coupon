package com.mall.common.interceptor;

import com.mall.common.constants.CommonConstant;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;

final class GatewayAuthVerifier {
    static final String HEADER = "X-Gateway-Auth";
    private static final String DOMAIN = "mall-gateway-auth-v1";
    private static final String ALGORITHM = "HmacSHA256";
    private static final long WINDOW_MS = 5_000L;
    private static final Base64.Decoder DECODER = Base64.getUrlDecoder();
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();

    record Identity(long userId, String role, String merchantBinding) {
    }

    private final ThreadLocal<Mac> mac;

    GatewayAuthVerifier(String internalKey) {
        if (CommonConstant.DEFAULT_INTERNAL_KEY.equals(internalKey)) {
            this.mac = null;
        } else {
            byte[] key = newMac(internalKey.getBytes(StandardCharsets.UTF_8)).doFinal(DOMAIN.getBytes(StandardCharsets.UTF_8));
            this.mac = ThreadLocal.withInitial(() -> newMac(key));
        }
    }

    Identity verify(String attestation, long nowMs) {
        if (mac == null || !attestation.startsWith("v1.")) {
            return null;
        }
        int len = attestation.length();
        int separator = attestation.indexOf('.', 3);
        if (separator < 0 || len - separator != 44) {
            return null;
        }
        byte[] signed = asciiBytes(attestation, 0, separator);
        byte[] signature = asciiBytes(attestation, separator + 1, len);
        if (signed == null || signature == null) {
            return null;
        }
        if (!MessageDigest.isEqual(ENCODER.encode(mac.get().doFinal(signed)), signature)) {
            return null;
        }
        try {
            String decoded = new String(DECODER.decode(attestation.substring(3, separator)), StandardCharsets.ISO_8859_1);
            int p1 = decoded.indexOf('|');
            if (p1 <= 0) {
                return null;
            }
            int p2 = decoded.indexOf('|', p1 + 1);
            if (p2 < 0) {
                return null;
            }
            int p3 = decoded.indexOf('|', p2 + 1);
            if (p3 < 0) {
                return null;
            }
            int p4 = decoded.indexOf('|', p3 + 1);
            if (p4 < 0) {
                return null;
            }
            int p5 = decoded.indexOf('|', p4 + 1);
            if (p5 < 0 || decoded.indexOf('|', p5 + 1) >= 0) {
                return null;
            }
            if (p4 == p3 + 1 || decode(decoded.substring(p3 + 1, p4)).isBlank()) {
                return null;
            }
            long expiry = Long.parseLong(decoded, p4 + 1, p5, 10);
            long issuedAt = Long.parseLong(decoded, p5 + 1, decoded.length(), 10);
            if (issuedAt < nowMs - WINDOW_MS || issuedAt > nowMs + WINDOW_MS || expiry <= nowMs / 1000L) {
                return null;
            }
            String role = decode(decoded.substring(p1 + 1, p2));
            if (role.isBlank()) {
                return null;
            }
            String merchantBinding = p3 == p2 + 1 ? null : decode(decoded.substring(p2 + 1, p3));
            return new Identity(Long.parseLong(decoded, 0, p1, 10), role, merchantBinding);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static byte[] asciiBytes(String value, int start, int end) {
        byte[] bytes = new byte[end - start];
        for (int i = start; i < end; i++) {
            char c = value.charAt(i);
            if ((c & ~0x7f) != 0) {
                return null;
            }
            bytes[i - start] = (byte) c;
        }
        return bytes;
    }

    private static String decode(String value) {
        return new String(DECODER.decode(value), StandardCharsets.UTF_8);
    }

    private static Mac newMac(byte[] key) {
        try {
            Mac result = Mac.getInstance(ALGORITHM);
            result.init(new SecretKeySpec(key, ALGORITHM));
            return result;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot initialize gateway attestation HMAC", e);
        }
    }
}
