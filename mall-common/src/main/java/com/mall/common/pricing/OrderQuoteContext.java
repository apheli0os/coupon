package com.mall.common.pricing;

import com.mall.common.message.OrderQueryResult;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Date;
import java.util.HexFormat;
import java.util.function.LongSupplier;

@Component
@ConditionalOnProperty(name = "mall.checkout.quote-context.enabled", havingValue = "true")
public final class OrderQuoteContext {
    public record Price(BigDecimal amount, String product, Long merchant) { }

    private static final int MAX_LENGTH = 2048;
    private static final long LIFETIME_MS = 3000;
    private static final String ISSUER = "mall.order.quote.v1";
    private static final String COMPACT_PREFIX = "q1.";
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final int SIGNATURE_SEGMENT_LENGTH = 44;
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder DECODER = Base64.getUrlDecoder();

    private final SecretKey key;
    private final JwtParser parser;
    private final ThreadLocal<Mac> mac;
    private final boolean fastCrypto;
    private final LongSupplier clock;
    private final Counter issued;
    private final Counter used;
    private final Counter fallback;
    private final Counter compactIssued;
    private final Counter compactVerified;

    @Autowired
    public OrderQuoteContext(@Value("${MALL_QUOTE_CONTEXT_KEY:}") String secret, MeterRegistry meters,
                             @Value("${mall.checkout.fast-crypto:false}") boolean fastCrypto) {
        this(secret, meters, System::currentTimeMillis, fastCrypto);
    }

    public OrderQuoteContext(String secret, MeterRegistry meters) {
        this(secret, meters, System::currentTimeMillis, false);
    }

    OrderQuoteContext(String secret, MeterRegistry meters, LongSupplier clock) {
        this(secret, meters, clock, false);
    }

    OrderQuoteContext(String secret, MeterRegistry meters, LongSupplier clock, boolean fastCrypto) {
        if (secret == null || !secret.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("Configure an independent 32-byte hex key for quote contexts");
        }
        this.clock = clock;
        this.fastCrypto = fastCrypto;
        byte[] rawKey = HexFormat.of().parseHex(secret);
        key = Keys.hmacShaKeyFor(rawKey);
        parser = Jwts.parser().verifyWith(key).requireIssuer(ISSUER).clock(() -> new Date(clock.getAsLong())).build();
        mac = ThreadLocal.withInitial(() -> newMac(rawKey));
        issued = meters.counter("mall.checkout.quote.context", "outcome", "issued");
        used = meters.counter("mall.checkout.quote.context", "outcome", "used");
        fallback = meters.counter("mall.checkout.quote.context", "outcome", "fallback");
        compactIssued = meters.counter("mall.checkout.quote.context.compact", "action", "issued");
        compactVerified = meters.counter("mall.checkout.quote.context.compact", "action", "verified");
        meters.gauge("mall.checkout.quote.context.fast_crypto", this, context -> context.fastCrypto ? 1.0 : 0.0);
    }

    public String issue(OrderQueryResult order, long buyer, String orderId) {
        if (buyer <= 0 || orderId == null || orderId.isBlank() || orderId.length() > 64 || order == null
                || !orderId.equals(order.getOrderId()) || !Long.valueOf(buyer).equals(order.getUserId())
                || !Integer.valueOf(0).equals(order.getStatus()) || order.getCouponId() != null
                || order.getReleaseReason() != null || order.getTotalAmount() == null
                || order.getTotalAmount().signum() <= 0 || order.getTotalAmount().precision() > 20
                || order.getTotalAmount().scale() < 0 || order.getTotalAmount().scale() > 2
                || order.getProductCode() == null || order.getProductCode().isBlank() || order.getProductCode().length() > 128) {
            return null;
        }
        long now = clock.getAsLong();
        String token = fastCrypto ? issueCompact(order, buyer, orderId, now) : issueJwt(order, buyer, orderId, now);
        if (token.length() > MAX_LENGTH) {
            return null;
        }
        issued.increment();
        if (fastCrypto) {
            compactIssued.increment();
        }
        return token;
    }

    private String issueJwt(OrderQueryResult order, long buyer, String orderId, long now) {
        return Jwts.builder().issuer(ISSUER).subject(Long.toString(buyer)).id(orderId)
                .issuedAt(new Date(now)).expiration(new Date(now + LIFETIME_MS))
                .claim("amount", order.getTotalAmount().toPlainString()).claim("sku", order.getProductCode())
                .claim("merchant", order.getMerchantId() == null ? null : order.getMerchantId().toString())
                .signWith(key, Jwts.SIG.HS256).compact();
    }

    private String issueCompact(OrderQueryResult order, long buyer, String orderId, long now) {
        String merchant = order.getMerchantId() == null ? "" : order.getMerchantId().toString();
        String payload = buyer + "|" + encode(orderId) + "|" + now + "|" + (now + LIFETIME_MS)
                + "|" + order.getTotalAmount().toPlainString() + "|" + merchant + "|" + encode(order.getProductCode());
        String signed = COMPACT_PREFIX + encode(payload);
        byte[] digest = mac.get().doFinal(signed.getBytes(StandardCharsets.US_ASCII));
        return signed + "." + ENCODER.encodeToString(digest);
    }

    public Price price(String token, long buyer, String orderId) {
        Price price = verify(token, buyer, orderId);
        (price == null ? fallback : used).increment();
        return price;
    }

    private Price verify(String token, long buyer, String orderId) {
        if (buyer <= 0 || orderId == null || orderId.isBlank() || token == null || token.length() > MAX_LENGTH || token.isBlank()) {
            return null;
        }
        if (fastCrypto && token.startsWith(COMPACT_PREFIX)) {
            Price price = verifyCompact(token, buyer, orderId);
            if (price != null) {
                compactVerified.increment();
            }
            return price;
        }
        return verifyJwt(token, buyer, orderId);
    }

    private Price verifyCompact(String token, long buyer, String orderId) {
        int separator = token.indexOf('.', COMPACT_PREFIX.length());
        if (separator <= COMPACT_PREFIX.length() || token.length() - separator != SIGNATURE_SEGMENT_LENGTH
                || token.indexOf('.', separator + 1) >= 0) {
            return null;
        }
        byte[] signed = token.substring(0, separator).getBytes(StandardCharsets.US_ASCII);
        byte[] actualSig = token.substring(separator + 1).getBytes(StandardCharsets.US_ASCII);
        byte[] expectedSig = ENCODER.encode(mac.get().doFinal(signed));
        if (!MessageDigest.isEqual(expectedSig, actualSig)) {
            return null;
        }
        try {
            String decoded = new String(DECODER.decode(token.substring(COMPACT_PREFIX.length(), separator)), StandardCharsets.UTF_8);
            String[] fields = decoded.split("\\|", -1);
            if (fields.length != 7) {
                return null;
            }
            long tokenBuyer = Long.parseLong(fields[0]);
            String tokenOrderId = decode(fields[1]);
            long issuedAt = Long.parseLong(fields[2]);
            long expiresAt = Long.parseLong(fields[3]);
            long now = clock.getAsLong();
            if (tokenBuyer != buyer || !orderId.equals(tokenOrderId)
                    || issuedAt > now || expiresAt <= now || expiresAt - issuedAt != LIFETIME_MS) {
                return null;
            }
            BigDecimal amount = new BigDecimal(fields[4]);
            if (amount.signum() <= 0 || amount.precision() > 20 || amount.scale() < 0 || amount.scale() > 2) {
                return null;
            }
            Long merchant = fields[5].isEmpty() ? null : Long.valueOf(fields[5]);
            String sku = decode(fields[6]);
            if (sku.isBlank() || sku.length() > 128) {
                return null;
            }
            return new Price(amount, sku, merchant);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private Price verifyJwt(String token, long buyer, String orderId) {
        try {
            Claims data = parser.parseSignedClaims(token).getPayload();
            long now = clock.getAsLong();
            if (!orderId.equals(data.getId()) || !Long.toString(buyer).equals(data.getSubject())
                    || data.getIssuedAt() == null || data.getExpiration() == null
                    || data.getIssuedAt().getTime() > now || data.getExpiration().getTime() <= now
                    || data.getExpiration().getTime() - data.getIssuedAt().getTime() != LIFETIME_MS) {
                return null;
            }
            String raw = data.get("amount", String.class);
            String sku = data.get("sku", String.class);
            String merchant = data.get("merchant", String.class);
            if (raw == null || sku == null || sku.isBlank()) {
                return null;
            }
            BigDecimal amount = new BigDecimal(raw);
            return amount.signum() > 0 ? new Price(amount, sku, merchant == null ? null : Long.valueOf(merchant)) : null;
        } catch (JwtException | IllegalArgumentException invalid) {
            return null;
        }
    }

    private static String encode(String value) {
        return ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(DECODER.decode(value), StandardCharsets.UTF_8);
    }

    private static Mac newMac(byte[] rawKey) {
        try {
            Mac instance = Mac.getInstance(HMAC_ALGORITHM);
            instance.init(new SecretKeySpec(rawKey, HMAC_ALGORITHM));
            return instance;
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Cannot initialize quote context HMAC", failure);
        }
    }
}
