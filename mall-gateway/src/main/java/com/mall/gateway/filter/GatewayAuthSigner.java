package com.mall.gateway.filter;

import org.springframework.util.StringUtils;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Base64;

final class GatewayAuthSigner {
    static final String HEADER = "X-Gateway-Auth";
    private static final String DOMAIN = "mall-gateway-auth-v1";
    private static final String DEFAULT_INTERNAL_KEY = "mall-coupon-platform-default-internal-key-2026";
    private static final String ALGORITHM = "HmacSHA256";
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();

    private final ThreadLocal<Mac> mac;

    static GatewayAuthSigner configured(String internalKey) {
        if (!StringUtils.hasText(internalKey) || DEFAULT_INTERNAL_KEY.equals(internalKey.trim())) {
            return null;
        }
        return new GatewayAuthSigner(internalKey);
    }

    private GatewayAuthSigner(String internalKey) {
        byte[] key = newMac(internalKey.getBytes(StandardCharsets.UTF_8)).doFinal(DOMAIN.getBytes(StandardCharsets.UTF_8));
        this.mac = ThreadLocal.withInitial(() -> newMac(key));
    }

    String sign(long userId, String role, String merchantBinding, String jti, long expEpochSec, long issuedAtMs) {
        String payload = userId + "|" + encode(role) + "|" + encode(merchantBinding) + "|" + encode(jti)
                + "|" + expEpochSec + "|" + issuedAtMs;
        String signed = "v1." + encode(payload);
        return signed + "." + ENCODER.encodeToString(mac.get().doFinal(signed.getBytes(StandardCharsets.US_ASCII)));
    }

    private static String encode(String value) {
        return value == null ? "" : ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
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
