package com.mall.gateway.filter;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.springframework.util.StringUtils;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Date;
import java.util.function.LongSupplier;

final class VerifiedIdentities {
    private static final String METRIC = "mall.gateway.identity.cache.";
    private final Cache<ByteBuffer, Identity> parsed;
    private final JwtParser parser;
    private final LongSupplier clock;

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
        this.parser = parser;
        this.clock = clock;
        parsed = enabled ? Caffeine.newBuilder().maximumSize(8192)
                .expireAfterWrite(Duration.ofSeconds(2)).recordStats().build() : null;
    }

    void bind(MeterRegistry registry) {
        registry.gauge(METRIC + "enabled", parsed == null ? 0 : 1);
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
            Identity identity = read(parser.parseSignedClaims(raw).getPayload());
            if (identity == null || !identity.current(clock.getAsLong())) {
                return null;
            }
            if (key != null && identity.expires() != Long.MAX_VALUE && StringUtils.hasText(identity.jti())) {
                parsed.put(key, identity);
            }
            return identity;
        } catch (RuntimeException invalid) {
            return null;
        }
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

    private static ByteBuffer fingerprint(String raw) {
        if (raw.length() > 4096) {
            return null;
        }
        for (int i = 0; i < raw.length(); i++) {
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
}
