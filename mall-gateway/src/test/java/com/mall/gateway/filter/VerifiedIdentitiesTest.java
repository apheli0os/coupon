package com.mall.gateway.filter;

import io.jsonwebtoken.Jwts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class VerifiedIdentitiesTest {
    private final ReactiveStringRedisTemplate redis = mock();
    private final String jti = UUID.randomUUID().toString();
    private final String blacklist = "auth:jwt:blacklist:" + jti;
    private final AtomicLong time = new AtomicLong(100_000L);
    private final String keyText = UUID.randomUUID().toString();
    private final String internal = UUID.randomUUID().toString();
    private final SecretKey key = io.jsonwebtoken.security.Keys.hmacShaKeyFor(
            keyText.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final AuthGlobalFilter filter = new AuthGlobalFilter(keyText, redis, internal, true, time::get);

    @Test
    void eachHitRechecksRevocationAndSignsCurrentTimeEvenAfterRepeatedHits() {
        filter.bindMeters(meters);
        when(redis.hasKey(blacklist)).thenReturn(Mono.just(false), Mono.just(false), Mono.just(true),
                Mono.error(new IllegalStateException()), Mono.empty());
        String bearer = token(11, "BUYER");
        HttpHeaders first = send(filter, bearer, null);
        time.incrementAndGet();
        HttpHeaders next = send(filter, bearer, null);
        assertNotNull(first.getFirst(GatewayAuthSigner.HEADER));
        assertNotEquals(first.getFirst(GatewayAuthSigner.HEADER), next.getFirst(GatewayAuthSigner.HEADER));
        send(filter, bearer, HttpStatus.UNAUTHORIZED);
        send(filter, bearer, HttpStatus.SERVICE_UNAVAILABLE);
        send(filter, bearer, HttpStatus.SERVICE_UNAVAILABLE);
        verify(redis, times(5)).hasKey(blacklist);
        assertEquals(1, meters.get("mall.gateway.identity.cache.enabled").gauge().value());
        assertEquals(4, meters.get("mall.gateway.identity.cache.hits").functionCounter().count());
        assertEquals(1, meters.get("mall.gateway.identity.cache.misses").functionCounter().count());
    }

    @Test
    void sameJtiCannotSubstituteClaimsOrAChangedSignature() {
        when(redis.hasKey(blacklist)).thenReturn(Mono.just(false));
        String first = token(11, " ");
        String other = token(12, "MERCHANT");
        assertEquals("USER", send(filter, first, null).getFirst("X-User-Role"));
        assertEquals("MERCHANT", send(filter, other, null).getFirst("X-User-Role"));
        assertEquals("11", send(filter, first, null).getFirst("X-User-Id"));
        assertEquals("12", send(filter, other, null).getFirst("X-User-Id"));
        SecretKey unrelated = Jwts.SIG.HS256.key().build();
        String invalid = Jwts.builder().id(jti).claim("userId", 11).expiration(new Date(200_000L))
                .signWith(unrelated).compact();
        send(filter, invalid, HttpStatus.UNAUTHORIZED);
        send(filter, token("invalid", null), HttpStatus.UNAUTHORIZED);
        send(filter, Jwts.builder().claim("userId", 11).signWith(key).compact(), HttpStatus.UNAUTHORIZED);
        send(filter, Jwts.builder().id(jti).signWith(key).compact(), HttpStatus.UNAUTHORIZED);
        verify(redis, times(4)).hasKey(blacklist);
    }

    @Test
    void rejectsExpiredPrematureAndExpiringDuringRedisLookup() {
        when(redis.hasKey(blacklist)).thenReturn(Mono.just(false));
        String bearer = token(11, null);
        send(filter, bearer, null);
        time.set(99_999L);
        send(filter, bearer, HttpStatus.UNAUTHORIZED);
        time.set(100_000L);
        send(filter, bearer, null);
        time.set(107_000L);
        send(filter, bearer, HttpStatus.UNAUTHORIZED);
        time.set(101_000L);
        when(redis.hasKey(blacklist)).thenReturn(Mono.fromSupplier(() -> {
            time.set(107_000L);
            return false;
        }));
        send(filter, bearer, HttpStatus.UNAUTHORIZED);
        verify(redis, times(3)).hasKey(blacklist);
    }

    @Test
    void uncachedWhenDisabledOrUnboundedAndOutsideSizeLimit() {
        filter.bindMeters(meters);
        when(redis.hasKey(blacklist)).thenReturn(Mono.just(false));
        String unbounded = Jwts.builder().id(jti).claim("userId", 11).signWith(key).compact();
        String oversized = Jwts.builder().id(jti).claim("userId", 11).claim("pad", "a".repeat(5000))
                .expiration(new Date(200_000L)).signWith(key).compact();
        for (int i = 0; i < 2; i++) {
            assertNull(send(filter, unbounded, null).getFirst(GatewayAuthSigner.HEADER));
            assertNotNull(send(filter, oversized, null).getFirst(GatewayAuthSigner.HEADER));
        }
        assertEquals(0, meters.get("mall.gateway.identity.cache.hits").functionCounter().count());
        assertEquals(2, meters.get("mall.gateway.identity.cache.misses").functionCounter().count());
        var disabled = new AuthGlobalFilter(keyText, redis, internal, false, time::get);
        var standalone = new SimpleMeterRegistry();
        disabled.bindMeters(standalone);
        assertEquals(0, standalone.get("mall.gateway.identity.cache.enabled").gauge().value());
        assertNotNull(send(disabled, token(11, "BUYER"), null));
        assertNull(standalone.find("mall.gateway.identity.cache.hits").functionCounter());
    }

    @Test
    void prometheusKeepsTheSameStageAndLookupNamesAcrossRealAuthorization() {
        var prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            var observe = new PaymentGatewayTiming(prometheus);
            filter.bindMeters(prometheus);
            when(redis.hasKey(blacklist)).thenReturn(Mono.just(false));
            String bearer = token(11, "BUYER");
            for (int i = 0; i < 2; i++) {
                var exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/api/orders/42/pay-confirmed")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + bearer));
                exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                        Route.async().id("order-confirmed-pay-route").uri("http://localhost").predicate(ex -> true).build());
                observe.filter(exchange, request -> filter.filter(request, authorized -> {
                    PaymentGatewayTiming.enteredAdmission(authorized);
                    authorized.getResponse().setStatusCode(HttpStatus.OK);
                    return authorized.getResponse().setComplete();
                })).block();
            }
            String metrics = prometheus.scrape();
            assertTrue(metrics.contains("mall_gateway_identity_cache_enabled 1.0"));
            assertTrue(metrics.contains("mall_gateway_identity_cache_hits_total 1.0"));
            assertTrue(metrics.contains("mall_gateway_identity_cache_misses_total 1.0"));
            assertEquals(6, metrics.lines().filter(line -> line.startsWith("mall_gateway_payment_stage_seconds_count{")
                    && line.endsWith(" 2.0")).count());
            assertEquals(0, metrics.lines().filter(line -> line.contains(jti) || line.contains(bearer)).count());
        } finally {
            prometheus.close();
        }
    }

    private String token(Object userId, String role) {
        return Jwts.builder().id(jti).claim("userId", userId).claim("role", role)
                .notBefore(new Date(100_000L)).expiration(new Date(107_000L)).signWith(key).compact();
    }

    private HttpHeaders send(AuthGlobalFilter auth, String bearer, HttpStatus rejection) {
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/api/orders/42/pay-confirmed")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + bearer)
                .header(GatewayAuthSigner.HEADER, "untrusted"));
        AtomicReference<HttpHeaders> forwarded = new AtomicReference<>();
        auth.filter(exchange, request -> {
            forwarded.set(request.getRequest().getHeaders());
            return Mono.empty();
        }).block();
        if (rejection != null) {
            assertNull(forwarded.get());
            assertEquals(rejection, exchange.getResponse().getStatusCode());
        } else {
            assertNotNull(forwarded.get());
        }
        return forwarded.get();
    }

    @Test
    void fastCryptoDirectJwtVerifiesHs256Hs384Hs512AndRejectsForgedOrMalformedTokens() {
        var longSecret = "s".repeat(64);
        var longKey = io.jsonwebtoken.security.Keys.hmacShaKeyFor(longSecret.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var fastFilter = new AuthGlobalFilter(longSecret, redis, internal, true, true, time::get);
        var fastMeters = new SimpleMeterRegistry();
        fastFilter.bindMeters(fastMeters);
        when(redis.hasKey(blacklist)).thenReturn(Mono.just(false));

        String hs256 = Jwts.builder().id(jti).claim("userId", 11).claim("role", "BUYER").claim("merchantBinding", "m-1")
                .notBefore(new Date(100_000L)).expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS256).compact();
        String hs384 = Jwts.builder().id(jti).claim("userId", "12").claim("role", " ")
                .expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS384).compact();
        String hs512 = Jwts.builder().id(jti).claim("userId", 13).claim("role", "ADMIN")
                .notBefore(new Date(100_000L)).expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS512).compact();

        HttpHeaders firstHeaders = send(fastFilter, hs256, null);
        assertEquals("11", firstHeaders.getFirst("X-User-Id"));
        assertEquals("BUYER", firstHeaders.getFirst("X-User-Role"));
        assertNotNull(firstHeaders.getFirst(GatewayAuthSigner.HEADER));
        send(fastFilter, hs256, null);

        HttpHeaders secondHeaders = send(fastFilter, hs384, null);
        assertEquals("12", secondHeaders.getFirst("X-User-Id"));
        assertEquals("USER", secondHeaders.getFirst("X-User-Role"));

        HttpHeaders thirdHeaders = send(fastFilter, hs512, null);
        assertEquals("13", thirdHeaders.getFirst("X-User-Id"));
        assertEquals("ADMIN", thirdHeaders.getFirst("X-User-Role"));

        var encoder = java.util.Base64.getUrlEncoder().withoutPadding();
        String noneAlg = encoder.encodeToString("{\"alg\":\"none\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "." + encoder.encodeToString("{\"userId\":11,\"jti\":\"x\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".sig";
        String critHeader = encoder.encodeToString("{\"alg\":\"HS256\",\"crit\":[\"exp\"]}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "." + encoder.encodeToString("{\"userId\":11,\"jti\":\"x\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".sig";
        String tampered = hs512.substring(0, hs512.length() - 1) + (hs512.endsWith("A") ? "B" : "A");

        for (String bad : java.util.List.of("not-a-jwt", "a.b", "a.b.c.d", "a b.c.d", noneAlg, critHeader, tampered)) {
            send(fastFilter, bad, HttpStatus.UNAUTHORIZED);
        }

        String badUserId = Jwts.builder().id(jti).claim("userId", java.util.Map.of("k", "v"))
                .expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS256).compact();
        String badMerchant = Jwts.builder().id(jti).claim("userId", 11).claim("merchantBinding", 123)
                .expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS256).compact();
        String expired = Jwts.builder().id(jti).claim("userId", 11)
                .expiration(new Date(99_000L)).signWith(longKey, Jwts.SIG.HS256).compact();
        String premature = Jwts.builder().id(jti).claim("userId", 11)
                .notBefore(new Date(101_000L)).expiration(new Date(107_000L)).signWith(longKey, Jwts.SIG.HS256).compact();
        for (String bad : java.util.List.of(badUserId, badMerchant, expired, premature)) {
            send(fastFilter, bad, HttpStatus.UNAUTHORIZED);
        }

        var shortFast = new AuthGlobalFilter("k".repeat(36), redis, internal, false, true, time::get);
        send(shortFast, hs512, HttpStatus.UNAUTHORIZED);

        assertEquals(1.0, fastMeters.get("mall.gateway.fast_crypto.enabled").gauge().value());
        assertEquals(3.0, fastMeters.get("mall.gateway.identity.direct_verified").counter().count());
        assertEquals(1.0, fastMeters.get("mall.gateway.identity.cache.hits").functionCounter().count());
        fastMeters.close();
    }
}
