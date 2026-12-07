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
        int separator = attestation.indexOf('.', 3);
        if (separator < 0 || attestation.length() - separator != 44) {
            return null;
        }
        byte[] signed = attestation.substring(0, separator).getBytes(StandardCharsets.UTF_8);
        byte[] signature = attestation.substring(separator + 1).getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(ENCODER.encode(mac.get().doFinal(signed)), signature)) {
            return null;
        }
        try {
            String[] fields = decode(attestation.substring(3, separator)).split("\\|", -1);
            if (fields.length != 6 || decode(fields[3]).isBlank()) {
                return null;
            }
            long expiry = Long.parseLong(fields[4]);
            long issuedAt = Long.parseLong(fields[5]);
            if (issuedAt < nowMs - WINDOW_MS || issuedAt > nowMs + WINDOW_MS || expiry <= nowMs / 1000L) {
                return null;
            }
            String role = decode(fields[1]);
            if (role.isBlank()) {
                return null;
            }
            String merchantBinding = fields[2].isEmpty() ? null : decode(fields[2]);
            return new Identity(Long.parseLong(fields[0]), role, merchantBinding);
        } catch (IllegalArgumentException e) {
            return null;
        }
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
