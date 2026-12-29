package com.mall.gateway.filter;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaymentPriorityTest {
    private static final String PAY = "order-confirmed-pay";

    @Test
    void rolloutModesAndReadPathsCannotDenyAPayment() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.configurePriority("off");
            var mode = registry.get("mall.gateway.payment.priority.mode").gauge();
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();
            assertEquals(0.0, mode.value());
            assertEquals(100.0, share.value());
            factory.configurePriority("shadow");
            assertEquals(-1.0, mode.value());
            factory.configurePriority("enforce");
            assertEquals(1.0, mode.value());
            assertEquals(100.0, share.value());
            assertThrows(IllegalArgumentException.class, () -> factory.configurePriority("invalid"));
            assertFalse(PaymentPriority.isIntake(PAY));
            assertFalse(PaymentPriority.isIntake("seckill-read"));
            assertTrue(PaymentPriority.isIntake("coupon-claim"));
        } finally {
            registry.close();
        }
    }

    @Test
    void parallelEntryRequestsShareTheDecisionForOneSecondAndIgnoreFakeKeys() {
        var clock = new MockClock();
        var drawn = new AtomicInteger(75);
        var policy = new PaymentPriority("enforce", clock::monotonicTime, () -> drawn.getAndSet(0));
        var claim = post("/api/coupon/claim/1/requests", "8");
        var buy = post("/api/seckill/3/buy", "8");
        assertFalse(policy.defer(claim, 100));
        assertFalse(policy.defer(MockServerWebExchange.from(MockServerHttpRequest.get("/receipt").build()), 50));
        assertFalse(policy.defer(MockServerWebExchange.from(MockServerHttpRequest.post("/claim").build()), 50));
        assertFalse(policy.defer(post("/claim", "invalid"), 50));
        assertFalse(policy.defer(post("/claim", "-2"), 50));
        assertTrue(policy.defer(claim, 50));
        assertTrue(policy.defer(buy, 50));
        assertFalse(policy.defer(post("/claim", "9"), 50));
        assertFalse(policy.defer(buy, 100));
        clock.add(Duration.ofSeconds(1));
        assertFalse(policy.defer(buy, 50));
    }

    @ParameterizedTest
    @CsvSource({"enforce,enforce,enforce,true", "enforce,shadow,enforce,false",
            "enforce,enforce,shadow,false", "shadow,enforce,enforce,false"})
    void onlyFreshPaymentPressureCanShedNewWork(String priorityMode, String intakeMode, String paymentMode, boolean block) {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.installPriority(new PaymentPriority(priorityMode, clock::monotonicTime, () -> 92));
            var payment = factory.apply(config(PAY, paymentMode));
            var claim = factory.apply(config("coupon-claim", intakeMode));
            var buy = factory.apply(config("seckill-buy", intakeMode));
            var read = factory.apply(config("seckill-read", intakeMode));
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();
            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy").getResponse().getStatusCode());
            for (int i = 0; i < 100; i++) {
                payment.filter(post("/api/orders/2/pay-confirmed", "1"), current -> {
                    current.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            clock.add(Duration.ofSeconds(2));
            assertEquals(80.0, share.value());
            var response = send(buy, "/api/seckill/3/buy").getResponse();
            assertEquals(block ? HttpStatus.TOO_MANY_REQUESTS : null, response.getStatusCode());
            if (block) {
                assertTrue(response.getBodyAsString().block().contains("NOT_FORWARDED"));
                assertEquals("1", response.getHeaders().getFirst("Retry-After"));
            }
            var coupon = send(claim, "/api/coupon/claim/1/requests").getResponse();
            assertEquals(block ? HttpStatus.TOO_MANY_REQUESTS : null, coupon.getStatusCode());
            assertEquals(block ? "payment_pressure" : null, response.getHeaders().getFirst("X-Mall-Admission-Reason"));
            assertEquals(block ? "payment_pressure" : null, coupon.getHeaders().getFirst("X-Mall-Admission-Reason"));
            assertNull(send(payment, "/api/orders/2/pay-confirmed").getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));
            assertNull(send(read, "/api/seckill/result").getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));
            String counter = block ? "mall.gateway.adaptive.rejected" : "mall.gateway.adaptive.would.reject";
            assertEquals(1.0, registry.get(counter).tag("route", "coupon-claim")
                    .tag(block ? "reason" : "scope", "payment_pressure").counter().count());
            assertNull(send(payment, "/api/orders/2/pay-confirmed").getResponse().getStatusCode());
            assertNull(send(read, "/api/seckill/result").getResponse().getStatusCode());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", "coupon-claim").gauge().value());
            clock.add(Duration.ofSeconds(4));
            assertEquals(100.0, share.value());
            assertNull(send(claim, "/api/coupon/claim/1/requests").getResponse().getStatusCode());
        } finally {
            registry.close();
        }
    }

    private static LatencyAdmissionGatewayFilterFactory factory(SimpleMeterRegistry registry) {
        return new LatencyAdmissionGatewayFilterFactory(registry,
                new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
    }

    private static LatencyAdmissionGatewayFilterFactory.Config config(String route, String mode) {
        var config = new LatencyAdmissionGatewayFilterFactory.Config();
        config.setMetricTag(route);
        config.setMode(mode);
        config.setInitial(20);
        config.setWindow(Duration.ofSeconds(2));
        return config;
    }

    private static MockServerWebExchange post(String path, String buyer) {
        return MockServerWebExchange.from(MockServerHttpRequest.post(path).header("X-User-Id", buyer).build());
    }

    private static MockServerWebExchange send(GatewayFilter filter, String path) {
        var exchange = post(path, "1");
        filter.filter(exchange, current -> Mono.empty()).block();
        return exchange;
    }
}
