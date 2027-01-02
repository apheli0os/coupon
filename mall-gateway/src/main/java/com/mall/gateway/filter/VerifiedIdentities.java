package com.mall.gateway.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.springframework.util.StringUtils;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Base64;
import java.util.Date;
import java.util.function.LongSupplier;

final class VerifiedIdentities {
    private static final String METRIC = "mall.gateway.identity.cache.";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
    private static final ThreadLocal<MessageDigest> SHA_256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", unavailable);
        }
    });

    private final Cache<ByteBuffer, Identity> parsed;
    private final JwtParser parser;
    private final LongSupplier clock;
    private final boolean fastCrypto;
    private final int keyLength;
    private final ThreadLocal<Mac> hs256;
    private final ThreadLocal<Mac> hs384;
    private final ThreadLocal<Mac> hs512;
    private volatile Counter directVerified;

    record Identity(long userId, String role, String merchant, String jti, long expires, long notBefore) {
        boolean current(long now) {
            return now < expires && now >= notBefore;
        }

        @Override
        public String toString() {
            return "VerifiedIdentity";
        }
    }

    VerifiedIdentities(JwtParser parser, boolean enabled, LongSupplier clock) {
        this(parser, enabled, clock, null, false);
    }

    VerifiedIdentities(JwtParser parser, boolean enabled, LongSupplier clock, byte[] secretBytes, boolean fastCrypto) {
        this.parser = parser;
        this.clock = clock;
        this.fastCrypto = fastCrypto && secretBytes != null && secretBytes.length >= 32;
        this.keyLength = secretBytes == null ? 0 : secretBytes.length;
        if (this.fastCrypto) {
            byte[] copy = secretBytes.clone();
            hs256 = ThreadLocal.withInitial(() -> newMac("HmacSHA256", copy));
            hs384 = copy.length >= 48 ? ThreadLocal.withInitial(() -> newMac("HmacSHA384", copy)) : null;
            hs512 = copy.length >= 64 ? ThreadLocal.withInitial(() -> newMac("HmacSHA512", copy)) : null;
        } else {
            hs256 = null;
            hs384 = null;
            hs512 = null;
        }
        parsed = enabled ? Caffeine.newBuilder().maximumSize(8192)
                .expireAfterWrite(Duration.ofSeconds(2)).recordStats().build() : null;
    }

    void bind(MeterRegistry registry) {
        registry.gauge(METRIC + "enabled", parsed == null ? 0 : 1);
        registry.gauge("mall.gateway.fast_crypto.enabled", fastCrypto ? 1 : 0);
        directVerified = registry.counter("mall.gateway.identity.direct_verified");
        if (parsed != null) {
            registry.more().counter(METRIC + "hits", Tags.empty(), parsed, cache -> cache.stats().hitCount());
            registry.more().counter(METRIC + "misses", Tags.empty(), parsed, cache -> cache.stats().missCount());
        }
    }

    Identity resolve(String token) {
        if (!StringUtils.hasText(token)) {
            return null;
        }
        try {
            String raw = token.startsWith("Bearer ") ? token.substring(7) : token;
            ByteBuffer key = parsed == null ? null : fingerprint(raw);
            if (key != null) {
                Identity known = parsed.getIfPresent(key);
                if (known != null) {
                    if (known.current(clock.getAsLong())) {
                        return known;
                    }
                    parsed.invalidate(key);
                    return null;
                }
            }
            Identity identity = fastCrypto ? parseDirect(raw) : read(parser.parseSignedClaims(raw).getPayload());
            if (identity == null || !identity.current(clock.getAsLong())) {
                return null;
            }
            if (fastCrypto) {
                Counter counter = directVerified;
                if (counter != null) {
                    counter.increment();
                }
            }
            if (key != null && identity.expires() != Long.MAX_VALUE && StringUtils.hasText(identity.jti())) {
                parsed.put(key, identity);
            }
            return identity;
        } catch (RuntimeException invalid) {
            return null;
        }
    }

    private Identity parseDirect(String raw) {
        int dot1 = raw.indexOf('.');
        if (dot1 <= 0) {
            return null;
        }
        int dot2 = raw.indexOf('.', dot1 + 1);
        if (dot2 <= dot1 + 1 || dot2 >= raw.length() - 1 || raw.indexOf('.', dot2 + 1) >= 0) {
            return null;
        }
        if (!isBase64UrlToken(raw)) {
            return null;
        }
        try {
            JsonNode header = MAPPER.readTree(URL_DECODER.decode(raw.substring(0, dot1)));
            if (header == null || !header.isObject() || header.has("crit") || header.has("zip")) {
                return null;
            }
            JsonNode algNode = header.get("alg");
            if (algNode == null || !algNode.isTextual()) {
                return null;
            }
            Mac mac = macFor(algNode.asText());
            if (mac == null) {
                return null;
            }
            byte[] signingInput = asciiBytes(raw, dot2);
            byte[] expected = URL_ENCODER.encode(mac.doFinal(signingInput));
            byte[] actual = raw.substring(dot2 + 1).getBytes(StandardCharsets.US_ASCII);
            if (actual.length != expected.length || !MessageDigest.isEqual(expected, actual)) {
                return null;
            }
            JsonNode payload = MAPPER.readTree(URL_DECODER.decode(raw.substring(dot1 + 1, dot2)));
            return readJson(payload);
        } catch (IOException | IllegalArgumentException | ArithmeticException invalid) {
            return null;
        }
    }

    private Mac macFor(String alg) {
        return switch (alg) {
            case "HS256" -> keyLength >= 32 && hs256 != null ? hs256.get() : null;
            case "HS384" -> keyLength >= 48 && hs384 != null ? hs384.get() : null;
            case "HS512" -> keyLength >= 64 && hs512 != null ? hs512.get() : null;
            default -> null;
        };
    }

    private static Identity readJson(JsonNode payload) {
        if (payload == null || !payload.isObject()) {
            return null;
        }
        JsonNode idNode = payload.get("userId");
        if (idNode == null || idNode.isNull()) {
            return null;
        }
        long userId;
        if (idNode.isIntegralNumber()) {
            userId = idNode.asLong();
        } else if (idNode.isTextual()) {
            userId = Long.parseLong(idNode.asText());
        } else {
            return null;
        }
        JsonNode roleNode = payload.get("role");
        String role = null;
        if (roleNode != null && !roleNode.isNull()) {
            if (!roleNode.isValueNode()) {
                return null;
            }
            role = roleNode.asText();
        }
        JsonNode merchantNode = payload.get("merchantBinding");
        String merchant = null;
        if (merchantNode != null && !merchantNode.isNull()) {
            if (!merchantNode.isTextual()) {
                return null;
            }
            merchant = merchantNode.asText();
        }
        JsonNode jtiNode = payload.get("jti");
        String jti = null;
        if (jtiNode != null && !jtiNode.isNull()) {
            if (!jtiNode.isTextual()) {
                return null;
            }
            jti = jtiNode.asText();
        }
        JsonNode expNode = payload.get("exp");
        long expires = Long.MAX_VALUE;
        if (expNode != null && !expNode.isNull()) {
            if (!expNode.isNumber()) {
                return null;
            }
            expires = Math.multiplyExact(expNode.longValue(), 1000L);
        }
        JsonNode nbfNode = payload.get("nbf");
        long notBefore = Long.MIN_VALUE;
        if (nbfNode != null && !nbfNode.isNull()) {
            if (!nbfNode.isNumber()) {
                return null;
            }
            notBefore = Math.multiplyExact(nbfNode.longValue(), 1000L);
        }
        return new Identity(userId, StringUtils.hasText(role) ? role : "USER", merchant, jti, expires, notBefore);
    }

    private static boolean isBase64UrlToken(String raw) {
        int len = raw.length();
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            boolean valid = c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
                    || c == '-' || c == '_' || c == '.';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private static byte[] asciiBytes(String raw, int len) {
        byte[] out = new byte[len];
        for (int i = 0; i < len; i++) {
            out[i] = (byte) raw.charAt(i);
        }
        return out;
    }

    private static Identity read(Claims claims) {
        Object id = claims.get("userId");
        if (id == null) {
            return null;
        }
        long userId = Long.parseLong(id.toString());
        Object assignedRole = claims.get("role");
        String role = assignedRole == null ? null : assignedRole.toString();
        Date exp = claims.getExpiration();
        Date nbf = claims.getNotBefore();
        return new Identity(userId, StringUtils.hasText(role) ? role : "USER",
                claims.get("merchantBinding", String.class), claims.getId(),
                exp == null ? Long.MAX_VALUE : exp.getTime(), nbf == null ? Long.MIN_VALUE : nbf.getTime());
    }

    private ByteBuffer fingerprint(String raw) {
        int len = raw.length();
        if (len > 4096) {
            return null;
        }
        if (fastCrypto) {
            byte[] ascii = new byte[len];
            for (int i = 0; i < len; i++) {
                char c = raw.charAt(i);
                if (c < 33 || c > 126) {
                    return null;
                }
                ascii[i] = (byte) c;
            }
            MessageDigest digest = SHA_256.get();
            digest.reset();
            return ByteBuffer.wrap(digest.digest(ascii)).asReadOnlyBuffer();
        }
        for (int i = 0; i < len; i++) {
            if (raw.charAt(i) < 33 || raw.charAt(i) > 126) {
                return null;
            }
        }
        try {
            byte[] value = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.US_ASCII));
            return ByteBuffer.wrap(value).asReadOnlyBuffer();
        } catch (NoSuchAlgorithmException unavailable) {
            return null;
        }
    }

    private static Mac newMac(String algorithm, byte[] keyBytes) {
        try {
            Mac instance = Mac.getInstance(algorithm);
            instance.init(new SecretKeySpec(keyBytes, algorithm));
            return instance;
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot initialize gateway JWT verifier", failure);
        }
    }
}
