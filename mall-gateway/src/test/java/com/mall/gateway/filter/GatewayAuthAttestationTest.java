package com.mall.gateway.filter;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class GatewayAuthAttestationTest {
    private static final String SECRET = "mall-coupon-platform-test-secret-key-2026";
    private static final String INTERNAL_KEY = "test-internal-key";
    private static final String HEADER = "X-Gateway-Auth";
    private static final String BINDING = "merchant|品牌";
    private static final String JTI = "approved|jti";
    private static final String PROTECTED_PATH = "/api/seckill/2001/buy";

    private final ReactiveStringRedisTemplate redis = mock();

    @Test
    void removesIncomingAttestationOnWhitelistedAndAuthenticatedRequestsWithoutRedis() {
        AuthGlobalFilter filter = new AuthGlobalFilter(SECRET, null, INTERNAL_KEY);
        for (String path : List.of("/api/auth/token", PROTECTED_PATH)) {
            HttpHeaders headers = forward(filter, path, token(new Date(System.currentTimeMillis() + 60_000)));
            assertNotNull(headers);
            assertNull(headers.getFirst(HEADER));
            assertNull(headers.getFirst("X-Internal-Key"));
        }
    }

    @Test
    void requiresAnExplicitPrivateKeyAndAnExpirationBeforeAttesting() {
        when(redis.hasKey("auth:jwt:blacklist:" + JTI)).thenReturn(Mono.just(false));
        Date expires = new Date(System.currentTimeMillis() + 60_000);
        for (String key : List.of("", "mall-coupon-platform-default-internal-key-2026")) {
            assertNull(forward(new AuthGlobalFilter(SECRET, redis, key), PROTECTED_PATH, token(expires)).getFirst(HEADER));
        }
        var configured = new AuthGlobalFilter(SECRET, redis, INTERNAL_KEY);
        assertNull(forward(configured, PROTECTED_PATH, token(null)).getFirst(HEADER));
        assertNull(forward(configured, "/api/auth/token", token(expires)).getFirst(HEADER));
    }

    @Test
    void replacesIncomingAttestationAfterCheckingBlacklistAndPreservesMerchantBinding() throws Exception {
        when(redis.hasKey("auth:jwt:blacklist:" + JTI)).thenReturn(Mono.just(false));
        long started = System.currentTimeMillis();
        Date expires = new Date(started + 60_000);
        HttpHeaders headers = forward(new AuthGlobalFilter(SECRET, redis, INTERNAL_KEY), PROTECTED_PATH, token(expires));
        assertNull(headers.getFirst("X-Internal-Key"));
        assertEquals(1, headers.get(HEADER).size());
        String[] parts = headers.getFirst(HEADER).split("\\.");
        assertEquals(3, parts.length);
        assertEquals("v1", parts[0]);
        byte[] derived = hmac(INTERNAL_KEY.getBytes(StandardCharsets.UTF_8), "mall-gateway-auth-v1");
        assertArrayEquals(hmac(derived, "v1." + parts[1]), Base64.getUrlDecoder().decode(parts[2]));
        String[] payload = decode(parts[1]).split("\\|", -1);
        assertEquals(6, payload.length);
        assertEquals("42", payload[0]);
        assertEquals("MERCHANT", decode(payload[1]));
        assertEquals(BINDING, decode(payload[2]));
        assertEquals(JTI, decode(payload[3]));
        assertEquals(expires.toInstant().getEpochSecond(), Long.parseLong(payload[4]));
        long issued = Long.parseLong(payload[5]);
        assertTrue(issued >= started && issued <= System.currentTimeMillis());
    }

    @Test
    void onlyRedisFalseAuthorizesForwarding() {
        AuthGlobalFilter filter = new AuthGlobalFilter(SECRET, redis, INTERNAL_KEY);
        var decisions = List.<Map.Entry<Mono<Boolean>, HttpStatus>>of(
                Map.entry(Mono.just(true), HttpStatus.UNAUTHORIZED),
                Map.entry(Mono.empty(), HttpStatus.SERVICE_UNAVAILABLE),
                Map.entry(Mono.error(new IllegalStateException("Redis unavailable")), HttpStatus.SERVICE_UNAVAILABLE));
        for (var decision : decisions) {
            when(redis.hasKey("auth:jwt:blacklist:" + JTI)).thenReturn(decision.getKey());
            var exchange = exchange(PROTECTED_PATH, token(new Date(System.currentTimeMillis() + 60_000)));
            AtomicReference<HttpHeaders> forwarded = new AtomicReference<>();
            filter.filter(exchange, request -> {
                forwarded.set(request.getRequest().getHeaders());
                return Mono.empty();
            }).block();
            assertNull(forwarded.get());
            assertEquals(decision.getValue(), exchange.getResponse().getStatusCode());
        }
    }

    private static HttpHeaders forward(AuthGlobalFilter filter, String path, String token) {
        AtomicReference<HttpHeaders> forwarded = new AtomicReference<>();
        filter.filter(exchange(path, token), request -> {
            forwarded.set(request.getRequest().getHeaders());
            return Mono.empty();
        }).block();
        return forwarded.get();
    }

    private static MockServerWebExchange exchange(String path, String token) {
        return MockServerWebExchange.from(MockServerHttpRequest.post(path)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HEADER, "client-attestation")
                .header("X-Internal-Key", "client-key")
                .build());
    }

    private static String token(Date expires) {
        return Jwts.builder().id(JTI).claim("userId", 42).claim("role", "MERCHANT").claim("merchantBinding", BINDING)
                .expiration(expires).signWith(Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8))).compact();
    }

    private static byte[] hmac(byte[] key, String text) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String text) {
        return new String(Base64.getUrlDecoder().decode(text), StandardCharsets.UTF_8);
    }
}
