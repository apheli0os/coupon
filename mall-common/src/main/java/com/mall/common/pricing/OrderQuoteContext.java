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

import javax.crypto.SecretKey;
import java.math.BigDecimal;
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
    private final SecretKey key;
    private final JwtParser parser;
    private final LongSupplier clock;
    private final Counter issued;
    private final Counter used;
    private final Counter fallback;

    @Autowired
    public OrderQuoteContext(@Value("${MALL_QUOTE_CONTEXT_KEY:}") String secret, MeterRegistry meters) {
        this(secret, meters, System::currentTimeMillis);
    }

    OrderQuoteContext(String secret, MeterRegistry meters, LongSupplier clock) {
        if (secret == null || !secret.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("Configure an independent 32-byte hex key for quote contexts");
        }
        this.clock = clock;
        key = Keys.hmacShaKeyFor(HexFormat.of().parseHex(secret));
        parser = Jwts.parser().verifyWith(key).requireIssuer(ISSUER).clock(() -> new Date(clock.getAsLong())).build();
        issued = meters.counter("mall.checkout.quote.context", "outcome", "issued");
        used = meters.counter("mall.checkout.quote.context", "outcome", "used");
        fallback = meters.counter("mall.checkout.quote.context", "outcome", "fallback");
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
        String token = Jwts.builder().issuer(ISSUER).subject(Long.toString(buyer)).id(orderId)
                .issuedAt(new Date(now)).expiration(new Date(now + LIFETIME_MS))
                .claim("amount", order.getTotalAmount().toPlainString()).claim("sku", order.getProductCode())
                .claim("merchant", order.getMerchantId() == null ? null : order.getMerchantId().toString())
                .signWith(key, Jwts.SIG.HS256).compact();
        if (token.length() > MAX_LENGTH) {
            return null;
        }
        issued.increment();
        return token;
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
}
