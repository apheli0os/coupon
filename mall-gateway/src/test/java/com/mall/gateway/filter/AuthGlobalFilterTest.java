package com.mall.gateway.filter;

import io.jsonwebtoken.Jwts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AuthGlobalFilterTest {

    @Test
    void gatewayRejectsDefaultSigningKeysOutsideExplicitLocalProfiles() {
        var environment = new org.springframework.mock.env.MockEnvironment();
        org.springframework.beans.factory.ObjectProvider<ReactiveStringRedisTemplate> provider = mock();
        for (String profiles : List.of("", "ha", "prod", "local,prod", "sharding", "dev,ha")) {
            environment.setActiveProfiles(profiles.isEmpty() ? new String[0] : profiles.split(","));
            for (String invalid : List.of("", " ", "mall-coupon-platform-default-secret-key-2026", "please-replace-with-k8s-secret-in-production")) {
                org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                        () -> new AuthGlobalFilter(invalid, provider, environment));
            }
            org.junit.jupiter.api.Assertions.assertThrows(io.jsonwebtoken.security.WeakKeyException.class,
                    () -> new AuthGlobalFilter("short", provider, environment));
            assertNotNull(new AuthGlobalFilter(SECRET, provider, environment));
        }
        for (String local : List.of("local", "dev")) {
            environment.setActiveProfiles(local);
            assertNotNull(new AuthGlobalFilter("", provider, environment));
        }
    }

    private static final String SECRET = "test-gateway-secret-key-at-least-32-bytes-long-2026";
    private final AuthGlobalFilter filter = new AuthGlobalFilter(SECRET);

    private String issueToken(Long userId, String role) {
        return issueTokenWithJti(userId, role, UUID.randomUUID().toString().replace("-", ""));
    }

    private String issueTokenWithJti(Long userId, String role, String jti) {
        SecretKey key = Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8));
        Date now = new Date();
        return Jwts.builder()
                .id(jti)
                .subject(String.valueOf(userId))
                .claim("userId", userId)
                .claim("role", role)
                .issuedAt(now)
                .expiration(new Date(now.getTime() + 60_000))
                .signWith(key)
                .compact();
    }

    @Test
    void shouldOverwriteForgedUserIdAndRoleHeadersInsteadOfAppending() {
        String token = issueToken(1001L, "USER");
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/seckill/2001")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header("X-User-Id", "9999")
                .header("X-User-Role", "ADMIN")
                .header("X-Internal-Key", "forged-internal-key")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        GatewayFilterChain chain = ex -> {
            forwarded.set(ex);
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();

        assertNotNull(forwarded.get());
        HttpHeaders headers = forwarded.get().getRequest().getHeaders();
        assertEquals(List.of("1001"), headers.get("X-User-Id"), "必须覆盖而非追加 X-User-Id");
        assertEquals(List.of("USER"), headers.get("X-User-Role"), "必须覆盖而非追加 X-User-Role");
        assertNull(headers.getFirst("X-Internal-Key"));
    }

    @Test
    void shouldBlockInternalEndpointsWithForbidden() {
        String token = issueToken(1001L, "ADMIN");
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/orders/internal/by-activity")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<Boolean> called = new AtomicReference<>(false);
        GatewayFilterChain chain = ex -> {
            called.set(true);
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();

        assertFalse(called.get(), "内部接口禁止放行");
        assertEquals(HttpStatus.FORBIDDEN, exchange.getResponse().getStatusCode());
    }

    @Test
    void shouldBlockInternalEndpointsWithMatrixParamsOrEncodedSegment() {
        String token = issueToken(1001L, "USER");
        for (String bypassPath : List.of(
                "/api/coupon/internal;bypass=1/settlement/unlock",
                "/api/orders/internal;x=1/ORD-1/apply-coupon",
                "/api/coupon/%69nternal/settlement/unlock")) {
            MockServerHttpRequest request = MockServerHttpRequest.post(bypassPath)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                    .header("X-Internal-Key", "mall-coupon-platform-default-internal-key-2026")
                    .build();
            MockServerWebExchange exchange = MockServerWebExchange.from(request);

            AtomicReference<Boolean> called = new AtomicReference<>(false);
            filter.filter(exchange, ex -> {
                called.set(true);
                return Mono.empty();
            }).block();

            assertFalse(called.get());
            assertEquals(HttpStatus.FORBIDDEN, exchange.getResponse().getStatusCode());
        }
    }

    @Test
    void shouldRejectMissingOrInvalidJwtWithUnauthorized() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/orders/12345")
                .header(HttpHeaders.AUTHORIZATION, "Bearer invalid.token.here")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, ex -> Mono.empty()).block();

        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
    }

    @Test
    void shouldStripForgedHeadersOnWhitelistPath() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/auth/token")
                .header("X-User-Id", "9999")
                .header("X-User-Role", "ADMIN")
                .header("X-Internal-Key", "forged-internal-key")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        filter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        assertNotNull(forwarded.get());
        assertNull(forwarded.get().getRequest().getHeaders().getFirst("X-User-Id"));
        assertNull(forwarded.get().getRequest().getHeaders().getFirst("X-User-Role"));
        assertNull(forwarded.get().getRequest().getHeaders().getFirst("X-Internal-Key"));
    }

    @Test
    void resultAuthorizationOutageIsCountedBeforeAnyOrderRequest() {
        var meters = new SimpleMeterRegistry();
        try {
            var observation = new OrderResultObservation(meters);
            ReactiveStringRedisTemplate redis = mock();
            when(redis.hasKey("auth:jwt:blacklist:down")).thenReturn(Mono.error(new IllegalStateException("offline")));
            var auth = new AuthGlobalFilter(SECRET, redis);
            var exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/seckill/result")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + issueTokenWithJti(1001L, "USER", "down")).build());
            exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                    Route.async().id("seckill-read-route").uri("http://localhost").predicate(any -> true).build());
            observation.filter(exchange, request -> auth.filter(request, forwarded -> Mono.error(new AssertionError()))).block();
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, exchange.getResponse().getStatusCode());
            assertEquals(1, meters.get("mall.gateway.result.unavailable").tag("reason", "auth_dependency").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void shouldRejectBlacklistedJtiAndAllowActiveJti() {
        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        when(redis.hasKey("auth:jwt:blacklist:revoked-jti")).thenReturn(Mono.just(true));
        when(redis.hasKey("auth:jwt:blacklist:active-jti")).thenReturn(Mono.just(false));
        AuthGlobalFilter redisFilter = new AuthGlobalFilter(SECRET, redis);

        String revokedToken = issueTokenWithJti(1001L, "USER", "revoked-jti");
        MockServerWebExchange blockedEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/coupon/my")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + revokedToken)
                        .build());
        AtomicReference<Boolean> blockedCalled = new AtomicReference<>(false);
        redisFilter.filter(blockedEx, ex -> {
            blockedCalled.set(true);
            return Mono.empty();
        }).block();
        assertFalse(blockedCalled.get());
        assertEquals(HttpStatus.UNAUTHORIZED, blockedEx.getResponse().getStatusCode());

        String activeToken = issueTokenWithJti(1001L, "USER", "active-jti");
        MockServerWebExchange okEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/coupon/my")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + activeToken)
                        .build());
        AtomicReference<Boolean> okCalled = new AtomicReference<>(false);
        redisFilter.filter(okEx, ex -> {
            okCalled.set(true);
            return Mono.empty();
        }).block();
        assertTrue(okCalled.get());

        String noJtiToken = issueTokenWithJti(1001L, "USER", null);
        MockServerWebExchange noJtiEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/coupon/my")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + noJtiToken)
                        .build());
        AtomicReference<Boolean> noJtiCalled = new AtomicReference<>(false);
        redisFilter.filter(noJtiEx, ex -> {
            noJtiCalled.set(true);
            return Mono.empty();
        }).block();
        assertFalse(noJtiCalled.get());
        assertEquals(HttpStatus.UNAUTHORIZED, noJtiEx.getResponse().getStatusCode());

        when(redis.hasKey("auth:jwt:blacklist:error-jti")).thenReturn(Mono.error(new RuntimeException("redis down")));
        String errToken = issueTokenWithJti(1001L, "USER", "error-jti");
        MockServerWebExchange errEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/coupon/my")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + errToken)
                        .build());
        AtomicReference<Boolean> errCalled = new AtomicReference<>(false);
        redisFilter.filter(errEx, ex -> {
            errCalled.set(true);
            return Mono.empty();
        }).block();
        assertFalse(errCalled.get());
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, errEx.getResponse().getStatusCode());
    }

    @Test
    void combinedTraceHeadersUseOnlyTheGeneratedIdForEverySubscription() {
        var redis = mock(ReactiveStringRedisTemplate.class);
        when(redis.hasKey("auth:jwt:blacklist:known")).thenReturn(Mono.just(false));
        var auth = new AuthGlobalFilter(SECRET, redis, UUID.randomUUID().toString());
        var trace = new TraceIdGlobalFilter(true, null);
        String token = issueTokenWithJti(1001L, "USER", "known");
        for (boolean anonymous : List.of(true, false)) {
            var request = MockServerHttpRequest.get(anonymous ? "/api/auth/token" : "/api/orders/1")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                    .header("X-User-Id", "9999").header("X-User-Role", "ADMIN")
                    .header("X-Internal-Key", "foreign").header(GatewayAuthSigner.HEADER, "foreign").build();
            var exchange = MockServerWebExchange.from(request);
            var observed = new java.util.ArrayList<String>();
            trace.filter(exchange, next -> {
                assertSame(request, next.getRequest());
                String id = next.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
                assertNotNull(id);
                next.getResponse().getHeaders().set(TraceIdGlobalFilter.TRACE_ID_HEADER, "changed-response");
                var marked = next.mutate().request(b -> b.header("tracestate", "external")
                        .header("traceparent", "external").header("baggage", "external")).build();
                return auth.filter(marked, forwarded -> Mono.fromRunnable(() -> {
                    var headers = forwarded.getRequest().getHeaders();
                    assertEquals(List.of(id), headers.get(TraceIdGlobalFilter.TRACE_ID_HEADER));
                    for (String name : List.of("traceparent", "tracestate", "baggage", "X-Internal-Key")) {
                        assertFalse(headers.containsKey(name));
                    }
                    assertEquals(anonymous ? null : List.of("1001"), headers.get("X-User-Id"));
                    assertEquals(anonymous ? null : List.of("USER"), headers.get("X-User-Role"));
                    if (anonymous) {
                        assertNull(headers.getFirst(GatewayAuthSigner.HEADER));
                    } else {
                        assertNotNull(headers.getFirst(GatewayAuthSigner.HEADER));
                        assertNotEquals("foreign", headers.getFirst(GatewayAuthSigner.HEADER));
                    }
                    observed.add(id);
                })).repeat(1).then();
            }).block();
            assertEquals(2, observed.size());
        }
    }

    @Test
    void combinedTraceKeepsTheResponseIdButNeverForwardsRejectedRequests() {
        var redis = mock(ReactiveStringRedisTemplate.class);
        when(redis.hasKey("auth:jwt:blacklist:revoked")).thenReturn(Mono.just(true));
        when(redis.hasKey("auth:jwt:blacklist:down")).thenReturn(Mono.error(new IllegalStateException()));
        var trace = new TraceIdGlobalFilter(true, null);
        var auth = new AuthGlobalFilter(SECRET, redis);
        for (String jti : List.of("internal", "invalid", "revoked", "down")) {
            String path = jti.equals("internal") ? "/api/orders/internal/by-activity" : "/api/orders/1";
            String token = jti.equals("invalid") ? "invalid" : issueTokenWithJti(1L, "USER", jti);
            var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).build());
            trace.filter(exchange, next -> auth.filter(next, forwarded -> Mono.error(new AssertionError()))).block();
            assertNotNull(exchange.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER));
            assertEquals(switch (jti) {
                case "internal" -> HttpStatus.FORBIDDEN;
                case "down" -> HttpStatus.SERVICE_UNAVAILABLE;
                default -> HttpStatus.UNAUTHORIZED;
            }, exchange.getResponse().getStatusCode());
        }
    }

    @Test
    void fastCryptoInternalPathGuardBlocksEncodedMatrixAndRawInternalSegments() {
        var redis = mock(ReactiveStringRedisTemplate.class);
        when(redis.hasKey("auth:jwt:blacklist:ok-jti")).thenReturn(Mono.just(false));
        var auth = new AuthGlobalFilter(SECRET, redis, UUID.randomUUID().toString(), true, true, System::currentTimeMillis);
        String token = issueTokenWithJti(1001L, "ADMIN", "ok-jti");

        for (String blocked : List.of("/api/orders/internal/by-activity", "/api/orders/INTERNAL/x",
                "/api/orders/internal;v=1/x", "/api/orders/%69nternal/x", "/api/orders//internal/x")) {
            var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(blocked)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).build());
            AtomicReference<Boolean> called = new AtomicReference<>(false);
            auth.filter(exchange, ex -> {
                called.set(true);
                return Mono.empty();
            }).block();
            assertFalse(called.get());
            assertEquals(HttpStatus.FORBIDDEN, exchange.getResponse().getStatusCode());
        }

        var allowed = MockServerWebExchange.from(MockServerHttpRequest.get("/api/orders/42/pay-confirmed")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).build());
        AtomicReference<Boolean> ok = new AtomicReference<>(false);
        auth.filter(allowed, ex -> {
            ok.set(true);
            return Mono.empty();
        }).block();
        assertTrue(ok.get());
    }
}
