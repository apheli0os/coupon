package com.mall.gateway.filter;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Date;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaymentGatewayTimingTest {
    private static final String SECRET = java.util.UUID.randomUUID().toString();
    private static final String INTERNAL_KEY = java.util.UUID.randomUUID().toString();
    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private final PaymentGatewayTiming timing = new PaymentGatewayTiming(registry);
    private final PaymentRoutingTimingFilter routing = new PaymentRoutingTimingFilter();

    @Test
    void completePaymentHasFiveDisjointIntervalsOneTotalFourDetailsAndAttestedCount() {
        var exchange = payment();
        assertTrue(timing.getOrder() < -100);
        assertEquals(Ordered.LOWEST_PRECEDENCE - 1, routing.getOrder());
        timing.filter(exchange, request -> respondFull(request, HttpStatus.OK, true)).block();
        assertPhase("verify", 1, 1);
        assertPhase("revocation_sign", 1, 5);
        assertPhase("quota_filters", 1, 4);
        assertPhase("admission_headers", 1, 13);
        assertPhase("write", 1, 8);
        assertPhase("total", 1, 31);
        assertDetail("redis_decision", 1, 2);
        assertDetail("sign", 1, 3);
        assertDetail("route", 1, 6);
        assertDetail("upstream", 1, 7);
        assertEquals(1, attestedCount());
        assertEquals(6, registry.get("mall.gateway.payment.stage").timers().size());
        assertEquals(4, registry.get("mall.gateway.payment.detail").timers().size());
        assertEquals(11, registry.getMeters().size());
        assertNull(exchange.getAttribute(PaymentGatewayTiming.class.getName()));
    }

    @Test
    void unattestedPaymentRecordsDetailsWithoutIncrementingAttested() {
        timing.filter(payment(), request -> respondFull(request, HttpStatus.OK, false)).block();
        assertPhase("revocation_sign", 1, 5);
        assertPhase("admission_headers", 1, 13);
        assertDetail("redis_decision", 1, 2);
        assertDetail("sign", 1, 3);
        assertDetail("route", 1, 6);
        assertDetail("upstream", 1, 7);
        assertEquals(0, attestedCount());
    }

    @Test
    void authFilterSplitsRedisDecisionSignAndTracksActualAttestation() {
        long now = 1_770_000_000_000L;
        String token = issueToken(1001L, "pay-jti-1", now);
        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        var decided = new AtomicBoolean();
        when(redis.hasKey("auth:jwt:blacklist:pay-jti-1")).thenAnswer(ignored -> Mono.defer(() -> {
            clock.add(Duration.ofMillis(2));
            decided.set(true);
            return Mono.just(false);
        }));
        var attestedAuth = new AuthGlobalFilter(SECRET, redis, INTERNAL_KEY, false, () -> {
            if (decided.compareAndSet(true, false)) {
                clock.add(Duration.ofMillis(3));
            }
            return now;
        });
        var attestedHeader = new AtomicReference<String>();
        timing.filter(paymentWithToken(token), request -> {
            clock.add(Duration.ofMillis(1));
            return attestedAuth.filter(request, forwarded -> {
                attestedHeader.set(forwarded.getRequest().getHeaders().getFirst(GatewayAuthSigner.HEADER));
                return completeAfterAuth(forwarded, HttpStatus.OK);
            });
        }).block();
        assertNotNull(attestedHeader.get());
        assertPhase("verify", 1, 1);
        assertPhase("revocation_sign", 1, 5);
        assertPhase("quota_filters", 1, 4);
        assertPhase("admission_headers", 1, 13);
        assertPhase("write", 1, 8);
        assertPhase("total", 1, 31);
        assertDetail("redis_decision", 1, 2);
        assertDetail("sign", 1, 3);
        assertDetail("route", 1, 6);
        assertDetail("upstream", 1, 7);
        assertEquals(1, attestedCount());

        var unattestedAuth = new AuthGlobalFilter(SECRET, redis, "", false, () -> {
            if (decided.compareAndSet(true, false)) {
                clock.add(Duration.ofMillis(3));
            }
            return now;
        });
        var unattestedHeader = new AtomicReference<String>();
        timing.filter(paymentWithToken(token), request -> {
            clock.add(Duration.ofMillis(1));
            return unattestedAuth.filter(request, forwarded -> {
                unattestedHeader.set(forwarded.getRequest().getHeaders().getFirst(GatewayAuthSigner.HEADER));
                return completeAfterAuth(forwarded, HttpStatus.OK);
            });
        }).block();
        assertNull(unattestedHeader.get());
        assertPhase("total", 2, 62);
        assertDetail("redis_decision", 2, 4);
        assertDetail("sign", 2, 6);
        assertDetail("route", 2, 12);
        assertDetail("upstream", 2, 14);
        assertEquals(1, attestedCount());

        var noRedisAuth = new AuthGlobalFilter(SECRET, null, INTERNAL_KEY, false, () -> now);
        timing.filter(paymentWithToken(token), request -> {
            clock.add(Duration.ofMillis(1));
            return noRedisAuth.filter(request, forwarded -> completeAfterAuth(forwarded, HttpStatus.OK));
        }).block();
        assertPhase("total", 3, 88);
        assertDetail("redis_decision", 2, 4);
        assertDetail("sign", 2, 6);
        assertDetail("route", 2, 12);
        assertDetail("upstream", 2, 14);
        assertEquals(1, attestedCount());
    }

    @Test
    void missingOrOutOfOrderDetailBoundariesKeepParentStagesAndSkipAllDetails() {
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorized(request, true);
            return completeAfterAuth(request, HttpStatus.OK);
        }).block();
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorizationDecided(request);
            clock.add(Duration.ofMillis(3));
            PaymentGatewayTiming.authorized(request, true);
            clock.add(Duration.ofMillis(4));
            PaymentGatewayTiming.enteredAdmission(request);
            clock.add(Duration.ofMillis(5));
            request.getResponse().setStatusCode(HttpStatus.OK);
            return request.getResponse().setComplete().then(Mono.fromRunnable(() -> clock.add(Duration.ofMillis(6))));
        }).block();
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.authorizationDecided(request);
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorized(request, true);
            return completeAfterAuth(request, HttpStatus.OK);
        }).block();
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorized(request, true);
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.authorizationDecided(request);
            return completeAfterAuth(request, HttpStatus.OK);
        }).block();
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorizationDecided(request);
            clock.add(Duration.ofMillis(3));
            PaymentGatewayTiming.authorized(request, true);
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.routed(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.enteredAdmission(request);
            clock.add(Duration.ofMillis(3));
            request.getResponse().setStatusCode(HttpStatus.OK);
            return request.getResponse().setComplete().then(Mono.fromRunnable(() -> clock.add(Duration.ofMillis(4))));
        }).block();
        timing.filter(payment(), request -> {
            clock.add(Duration.ofMillis(1));
            PaymentGatewayTiming.verified(request);
            clock.add(Duration.ofMillis(2));
            PaymentGatewayTiming.authorizationDecided(request);
            clock.add(Duration.ofMillis(3));
            PaymentGatewayTiming.authorized(request, true);
            clock.add(Duration.ofMillis(4));
            PaymentGatewayTiming.enteredAdmission(request);
            clock.add(Duration.ofMillis(5));
            request.getResponse().setStatusCode(HttpStatus.OK);
            return request.getResponse().setComplete().then(Mono.fromRunnable(() -> {
                clock.add(Duration.ofMillis(1));
                PaymentGatewayTiming.routed(request);
                clock.add(Duration.ofMillis(4));
            }));
        }).block();
        registry.get("mall.gateway.payment.stage").timers().forEach(timer -> assertEquals(6, timer.count()));
        registry.get("mall.gateway.payment.detail").timers().forEach(timer -> assertEquals(0, timer.count()));
        assertEquals(0, attestedCount());
    }

    @Test
    void ignoresOtherRoutesMissingStagesRejectionsErrorsAndCancellation() {
        timing.filter(exchange("other"), request -> respondFull(request, HttpStatus.OK, true)).block();
        timing.filter(payment(), request -> respondFull(request, HttpStatus.TOO_MANY_REQUESTS, true)).block();
        timing.filter(payment(), request -> respondFull(request, HttpStatus.INTERNAL_SERVER_ERROR, true)).block();
        timing.filter(payment(), request -> {
            request.getResponse().setStatusCode(HttpStatus.OK);
            return request.getResponse().setComplete();
        }).block();
        assertThrows(IllegalStateException.class, () -> timing.filter(payment(),
                request -> respondFull(request, HttpStatus.OK, true).then(Mono.error(new IllegalStateException()))).block());
        var cancelled = payment();
        timing.filter(cancelled, request -> respondFull(request, HttpStatus.OK, true).then(Mono.never())).subscribe().dispose();
        assertNull(cancelled.getAttribute(PaymentGatewayTiming.class.getName()));
        registry.get("mall.gateway.payment.stage").timers().forEach(timer -> assertEquals(0, timer.count()));
        registry.get("mall.gateway.payment.detail").timers().forEach(timer -> assertEquals(0, timer.count()));
        assertEquals(0, attestedCount());
    }

    private Mono<Void> respondFull(ServerWebExchange request, HttpStatus status, boolean attested) {
        clock.add(Duration.ofMillis(1));
        PaymentGatewayTiming.verified(request);
        clock.add(Duration.ofMillis(2));
        PaymentGatewayTiming.authorizationDecided(request);
        clock.add(Duration.ofMillis(3));
        PaymentGatewayTiming.authorized(request, attested);
        return completeAfterAuth(request, status);
    }

    private Mono<Void> completeAfterAuth(ServerWebExchange request, HttpStatus status) {
        clock.add(Duration.ofMillis(4));
        var mutated = request.mutate().build();
        PaymentGatewayTiming.enteredAdmission(mutated);
        clock.add(Duration.ofMillis(6));
        return routing.filter(mutated, routed -> {
            clock.add(Duration.ofMillis(7));
            routed.getResponse().setStatusCode(status);
            return routed.getResponse().setComplete().then(Mono.fromRunnable(() -> clock.add(Duration.ofMillis(8))));
        });
    }

    private String issueToken(long userId, String jti, long now) {
        var key = Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8));
        return Jwts.builder()
                .id(jti)
                .subject(String.valueOf(userId))
                .claim("userId", userId)
                .claim("role", "USER")
                .issuedAt(new Date(now - 1_000))
                .expiration(new Date(now + 60_000))
                .signWith(key)
                .compact();
    }

    private void assertPhase(String phase, long count, int milliseconds) {
        var timer = registry.get("mall.gateway.payment.stage").tag("phase", phase).timer();
        assertEquals(count, timer.count());
        assertEquals(milliseconds, timer.totalTime(TimeUnit.MILLISECONDS));
    }

    private void assertDetail(String phase, long count, int milliseconds) {
        var timer = registry.get("mall.gateway.payment.detail").tag("phase", phase).timer();
        assertEquals(count, timer.count());
        assertEquals(milliseconds, timer.totalTime(TimeUnit.MILLISECONDS));
    }

    private double attestedCount() {
        return registry.get("mall.gateway.payment.attested").counter().count();
    }

    private MockServerWebExchange payment() {
        return exchange("order-confirmed-pay-route");
    }

    private MockServerWebExchange paymentWithToken(String token) {
        var request = MockServerWebExchange.from(MockServerHttpRequest.post("/api/orders/42/pay-confirmed")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token));
        request.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                Route.async().id("order-confirmed-pay-route").uri("http://localhost").predicate(ignored -> true).build());
        return request;
    }

    private MockServerWebExchange exchange(String id) {
        var request = MockServerWebExchange.from(MockServerHttpRequest.post("/api/orders/42/pay-confirmed"));
        request.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                Route.async().id(id).uri("http://localhost").predicate(ignored -> true).build());
        return request;
    }
}
