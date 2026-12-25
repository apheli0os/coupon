package com.mall.gateway.filter;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaymentGatewayTimingTest {
    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private final PaymentGatewayTiming timing = new PaymentGatewayTiming(registry);

    @Test
    void completePaymentHasFiveDisjointIntervalsAndOneTotal() {
        var exchange = payment();
        assertTrue(timing.getOrder() < -100);
        timing.filter(exchange, request -> respond(request, HttpStatus.OK)).block();
        assertPhase("verify", 1);
        assertPhase("revocation_sign", 2);
        assertPhase("quota_filters", 3);
        assertPhase("admission_headers", 4);
        assertPhase("write", 5);
        assertPhase("total", 15);
        assertEquals(6, registry.getMeters().size());
        assertNull(exchange.getAttribute(PaymentGatewayTiming.class.getName()));
    }

    @Test
    void ignoresOtherRoutesMissingStagesRejectionsErrorsAndCancellation() {
        timing.filter(exchange("other"), request -> respond(request, HttpStatus.OK)).block();
        timing.filter(payment(), request -> respond(request, HttpStatus.TOO_MANY_REQUESTS)).block();
        timing.filter(payment(), request -> {
            request.getResponse().setStatusCode(HttpStatus.OK);
            return request.getResponse().setComplete();
        }).block();
        assertThrows(IllegalStateException.class, () -> timing.filter(payment(),
                request -> respond(request, HttpStatus.OK).then(Mono.error(new IllegalStateException()))).block());
        var cancelled = payment();
        timing.filter(cancelled, request -> respond(request, HttpStatus.OK).then(Mono.never())).subscribe().dispose();
        assertNull(cancelled.getAttribute(PaymentGatewayTiming.class.getName()));
        registry.get("mall.gateway.payment.stage").timers().forEach(timer -> assertEquals(0, timer.count()));
    }

    private Mono<Void> respond(ServerWebExchange request, HttpStatus status) {
        clock.add(Duration.ofMillis(1));
        PaymentGatewayTiming.verified(request);
        clock.add(Duration.ofMillis(2));
        PaymentGatewayTiming.authorized(request);
        clock.add(Duration.ofMillis(3));
        PaymentGatewayTiming.enteredAdmission(request.mutate().build());
        clock.add(Duration.ofMillis(4));
        request.getResponse().setStatusCode(status);
        return request.getResponse().setComplete().then(Mono.fromRunnable(() -> clock.add(Duration.ofMillis(5))));
    }

    private void assertPhase(String phase, int milliseconds) {
        var timer = registry.get("mall.gateway.payment.stage").tag("phase", phase).timer();
        assertEquals(1, timer.count());
        assertEquals(milliseconds, timer.totalTime(TimeUnit.MILLISECONDS));
    }

    private MockServerWebExchange payment() {
        return exchange("order-confirmed-pay-route");
    }

    private MockServerWebExchange exchange(String id) {
        var request = MockServerWebExchange.from(MockServerHttpRequest.post("/api/orders/42/pay-confirmed"));
        request.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                Route.async().id(id).uri("http://localhost").predicate(ignored -> true).build());
        return request;
    }
}
