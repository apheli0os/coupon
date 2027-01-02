package com.mall.common.pricing;

import com.mall.common.message.OrderQueryResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OrderQuoteContextTest {
    private static String secret() {
        return HexFormat.of().formatHex(io.jsonwebtoken.Jwts.SIG.HS256.key().build().getEncoded());
    }

    private static OrderQueryResult owned() {
        var row = new OrderQueryResult();
        row.setOrderId("order-A");
        row.setUserId(7L);
        row.setProductCode("商品:12-34");
        row.setMerchantId(9007199254740997L);
        row.setTotalAmount(new BigDecimal("120.40"));
        row.setStatus(0);
        return row;
    }

    @Test
    void matchesOnlyTheOriginalOrderAndBuyerWithinTheShortWindow() {
        var now = new AtomicLong(100_000);
        var key = secret();
        var metrics = new SimpleMeterRegistry();
        var issuer = new OrderQuoteContext(key, metrics, now::get);
        var reader = new OrderQuoteContext(key, metrics, now::get);
        String token = issuer.issue(owned(), 7, "order-A");
        assertNotNull(token);
        var expected = new OrderQuoteContext.Price(new BigDecimal("120.40"), "商品:12-34", 9007199254740997L);
        assertEquals(expected, reader.price(token, 7, "order-A"));
        assertNull(reader.price(token, 8, "order-A"));
        assertNull(reader.price(token, 7, "order-a"));
        assertNull(reader.price(token, 7, "order-B"));
        assertNull(new OrderQuoteContext(secret(), metrics, now::get).price(token, 7, "order-A"));
        now.set(99_999);
        assertNull(reader.price(token, 7, "order-A"));
        now.set(102_999);
        assertEquals(expected, reader.price(token, 7, "order-A"));
        now.set(103_000);
        assertNull(reader.price(token, 7, "order-A"));
        assertEquals(2, metrics.get("mall.checkout.quote.context").tag("outcome", "used").counter().count());
        metrics.close();
    }

    @Test
    void fallsBackWithoutProofAndNeverIssuesForAmbiguousOrClosedOrders() {
        var metrics = new SimpleMeterRegistry();
        assertThrows(IllegalArgumentException.class, () -> new OrderQuoteContext("", metrics));
        var service = new OrderQuoteContext(secret(), metrics);
        assertNull(service.price(null, 7, "order-A"));
        assertNull(service.price("invalid", 7, "order-A"));
        assertNull(service.price("x".repeat(2049), 7, "order-A"));
        var row = owned();
        assertNull(service.issue(row, 8, "order-A"));
        assertNull(service.issue(row, 7, "order-B"));
        row.setMerchantId(null);
        String token = service.issue(row, 7, "order-A");
        assertNull(service.price(token, 7, "order-A").merchant());
        row.setCouponId(3L);
        assertNull(service.issue(row, 7, "order-A"));
        row.setCouponId(null);
        row.setStatus(2);
        assertNull(service.issue(row, 7, "order-A"));
        row.setStatus(0);
        row.setTotalAmount(BigDecimal.ZERO);
        assertNull(service.issue(row, 7, "order-A"));
        metrics.close();
    }

    @Test
    void compactTokensEnforceSameWindowOwnershipTamperingAndRollingJwtCompatibility() {
        var now = new AtomicLong(100_000);
        var key = secret();
        var metrics = new SimpleMeterRegistry();
        var compactIssuer = new OrderQuoteContext(key, metrics, now::get, true);
        var compactReader = new OrderQuoteContext(key, metrics, now::get, true);
        var jwtIssuer = new OrderQuoteContext(key, metrics, now::get, false);
        var jwtReader = new OrderQuoteContext(key, metrics, now::get, false);

        String compact = compactIssuer.issue(owned(), 7, "order-A");
        assertNotNull(compact);
        org.junit.jupiter.api.Assertions.assertTrue(compact.startsWith("q1."));
        var expected = new OrderQuoteContext.Price(new BigDecimal("120.40"), "商品:12-34", 9007199254740997L);
        assertEquals(expected, compactReader.price(compact, 7, "order-A"));
        assertNull(compactReader.price(compact, 8, "order-A"));
        assertNull(compactReader.price(compact, 7, "order-a"));
        assertNull(compactReader.price(compact, 7, "order-B"));
        assertNull(new OrderQuoteContext(secret(), metrics, now::get, true).price(compact, 7, "order-A"));
        assertNull(compactReader.price(compact.substring(0, compact.length() - 1) + (compact.endsWith("A") ? "B" : "A"), 7, "order-A"));
        assertNull(compactReader.price("q1.bad", 7, "order-A"));
        assertNull(compactReader.price("q1.a.b.c", 7, "order-A"));
        assertNull(jwtReader.price(compact, 7, "order-A"));

        now.set(99_999);
        assertNull(compactReader.price(compact, 7, "order-A"));
        now.set(102_999);
        assertEquals(expected, compactReader.price(compact, 7, "order-A"));
        now.set(103_000);
        assertNull(compactReader.price(compact, 7, "order-A"));
        now.set(100_000);

        String jwt = jwtIssuer.issue(owned(), 7, "order-A");
        assertEquals(expected, compactReader.price(jwt, 7, "order-A"));

        var noMerchant = owned();
        noMerchant.setMerchantId(null);
        String noMerchantToken = compactIssuer.issue(noMerchant, 7, "order-A");
        assertNull(compactReader.price(noMerchantToken, 7, "order-A").merchant());

        assertEquals(2.0, metrics.get("mall.checkout.quote.context.compact").tag("action", "issued").counter().count());
        assertEquals(3.0, metrics.get("mall.checkout.quote.context.compact").tag("action", "verified").counter().count());
        metrics.close();
    }
}
