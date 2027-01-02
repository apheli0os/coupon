package com.mall.common.seckill;

import com.mall.common.message.SeckillOrderMessage;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;

public final class KafkaDurableCredential {

    public static final String PROTOCOL_V1 = "redis-kafka-durable-v1";
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final ThreadLocal<CachedMac> CACHED_MAC = new ThreadLocal<>();

    private record CachedMac(String secret, Mac mac) {
    }

    private KafkaDurableCredential() {
    }

    private static Mac hmacFor(String secret) {
        CachedMac cached = CACHED_MAC.get();
        if (cached != null && cached.secret().equals(secret)) {
            return cached.mac();
        }
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            CACHED_MAC.set(new CachedMac(secret, mac));
            return mac;
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Unable to sign kafka durable credential", failure);
        }
    }

    public static String sign(
            String secret,
            long activityId,
            long epoch,
            int slot,
            int version,
            String orderId,
            long userId,
            String requestKey) {
        Objects.requireNonNull(secret, "secret is required");
        Objects.requireNonNull(orderId, "orderId is required");
        Objects.requireNonNull(requestKey, "requestKey is required");
        if (secret.isBlank() || epoch < 1L || slot < 1 || version < 1 || orderId.isBlank() || requestKey.isBlank()) {
            throw new IllegalArgumentException("Invalid kafka durable allocation credential parameters");
        }
        String canonical = PROTOCOL_V1 + "|" + activityId + "|" + epoch + "|" + slot + "|" + version
                + "|" + orderId + "|" + userId + "|" + requestKey;
        byte[] digest = hmacFor(secret).doFinal(canonical.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest);
    }

    public static boolean verify(String secret, SeckillOrderMessage message, int maxStock) {
        if (secret == null || secret.isBlank() || message == null || maxStock < 1) {
            return false;
        }
        if (!PROTOCOL_V1.equals(message.getAdmissionProtocol())) {
            return false;
        }
        if (message.getActivityId() == null || message.getUserId() == null
                || message.getOrderId() == null || message.getOrderId().isBlank()
                || message.getRequestKey() == null || message.getRequestKey().isBlank()
                || message.getAdmissionEpoch() == null || message.getAdmissionEpoch() < 1L
                || message.getAllocationSlot() == null
                || message.getAllocationSlot() < 1 || message.getAllocationSlot() > maxStock
                || message.getAllocationVersion() == null || message.getAllocationVersion() < 1
                || message.getAllocationSignature() == null || message.getAllocationSignature().length() != 64) {
            return false;
        }
        String expected = sign(
                secret,
                message.getActivityId(),
                message.getAdmissionEpoch(),
                message.getAllocationSlot(),
                message.getAllocationVersion(),
                message.getOrderId(),
                message.getUserId(),
                message.getRequestKey());
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.US_ASCII),
                message.getAllocationSignature().getBytes(StandardCharsets.US_ASCII));
    }
}
