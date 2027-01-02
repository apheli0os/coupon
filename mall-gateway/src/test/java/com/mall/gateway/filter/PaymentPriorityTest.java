package com.mall.gateway.filter;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.TimeoutException;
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
            assertEquals(0.0, registry.get("mall.gateway.payment.reserve.used").counter().count());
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
    void onlyTheFirstHealthyRequestWithALiveDeferralObservesRecovery() {
        var clock = new MockClock();
        var policy = new PaymentPriority("enforce", true, clock::monotonicTime, () -> 95);
        var claim = post("/api/coupon/claim/1/requests", "18");
        var buy = post("/api/seckill/3/buy", "18");
        assertEquals(PaymentPriority.Decision.DEFER_EARLY, policy.evaluate(claim, 75, 100));
        assertEquals(PaymentPriority.Decision.ALLOW_AFTER_RECOVERY, policy.evaluate(buy, 100, 100));
        assertFalse(PaymentPriority.Decision.ALLOW_AFTER_RECOVERY.deferred());
        assertEquals(PaymentPriority.Decision.ALLOW, policy.evaluate(claim, 100, 100));
        clock.add(Duration.ofSeconds(2));
        assertTrue(policy.defer(buy, 50));
        clock.add(Duration.ofSeconds(2));
        assertEquals(PaymentPriority.Decision.ALLOW, policy.evaluate(claim, 100, 100));
    }

    @Test
    void parallelEntryRequestsShareTheDecisionForOneSecondAndIgnoreFakeKeys() {
        var clock = new MockClock();
        var drawn = new AtomicInteger(75);
        var policy = new PaymentPriority("enforce", clock::monotonicTime, () -> drawn.getAndSet(0));
        var claim = post("/api/coupon/claim/1/requests", "8");
        var buy = post("/api/seckill/3/buy", "8");
        assertFalse(policy.defer(claim, 100));
        assertFalse(policy.defer(buy, 50));
        assertFalse(policy.defer(MockServerWebExchange.from(MockServerHttpRequest.get("/receipt").build()), 50));
        assertFalse(policy.defer(MockServerWebExchange.from(MockServerHttpRequest.post("/claim").build()), 50));
        assertFalse(policy.defer(post("/claim", "invalid"), 50));
        assertFalse(policy.defer(post("/claim", "-2"), 50));
        clock.add(Duration.ofSeconds(1));
        assertTrue(policy.defer(claim, 50));
        assertTrue(policy.defer(buy, 50));
        assertFalse(policy.defer(post("/claim", "9"), 50));
        assertFalse(policy.defer(buy, 100));
        assertFalse(policy.defer(claim, 50));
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

    @Test
    void pressureCountersUseDecisionTimeOccupancyAndKeepPaymentCapacity() {
        for (boolean hold : new boolean[]{true, false}) {
            var clock = new MockClock();
            var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
            try {
                var factory = factory(registry);
                factory.configureRecoveryHold(hold);
                factory.installPriority(new PaymentPriority("enforce", clock::monotonicTime, () -> 60));
                var payConfig = config(PAY, "enforce");
                payConfig.setInitial(32);
                payConfig.setMaximum(128);
                var pay = factory.apply(payConfig);
                var buy = factory.apply(config("seckill-buy", "enforce"));
                var claim = factory.apply(config("coupon-claim", "enforce"));
                var share = registry.get("mall.gateway.payment.intake.percent").gauge();
                for (int expected : new int[]{25, 20, 16}) {
                    for (int n = 0; n < 100; n++) {
                        pay.filter(confirmedPayment("/api/orders/8/pay-confirmed", "8"), exchange -> {
                            exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                            return Mono.empty();
                        }).block();
                    }
                    clock.add(Duration.ofSeconds(2));
                    assertEquals(expected, registry.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
                }
                assertEquals(3.0, registry.get("mall.gateway.payment.urgent.cuts").tag("trigger", "failures")
                        .functionCounter().count());
                var running = new ArrayList<Disposable>();
                try {
                    for (int n = 0; n < 16; n++) {
                        running.add(pay.filter(confirmedPayment("/api/orders/1/pay-confirmed", "9" + n),
                                exchange -> Mono.never()).subscribe());
                    }
                    clock.add(Duration.ofMillis(3690));
                    assertEquals(50.0, share.value());
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, send(buy, "/api/seckill/1/buy", "70").getResponse().getStatusCode());
                    running.remove(0).dispose();
                    assertEquals(hold ? 50.0 : 71.0, share.value());
                    var first = send(buy, "/api/seckill/1/buy", "71");
                    var second = send(claim, "/api/coupon/claim/1/requests", "71");
                    assertEquals(hold ? HttpStatus.TOO_MANY_REQUESTS : null, first.getResponse().getStatusCode());
                    assertEquals(first.getResponse().getStatusCode(), second.getResponse().getStatusCode());
                    assertEquals(1, registry.get("mall.gateway.payment.intake.at.capacity").counter().count());
                    assertEquals(0, registry.get("mall.gateway.payment.intake.above.half.at.capacity").counter().count());
                    assertEquals(2, registry.get("mall.gateway.payment.intake.recovery.pressure").counter().count());
                    assertEquals(hold ? 2 : 0, registry.get("mall.gateway.payment.intake.recovery.held").counter().count());
                    var existing = confirmedPayment("/api/orders/9/pay-confirmed", "77");
                    pay.filter(existing, unused -> Mono.empty()).block();
                    assertNull(existing.getResponse().getStatusCode());
                } finally {
                    running.forEach(Disposable::dispose);
                }
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void approachingSoftLimitOrSlowPaymentsShrinkNewWorkBeforePaymentRejects() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.installPriority(new PaymentPriority("enforce", clock::monotonicTime, () -> 80));
            var paymentConfig = config(PAY, "enforce");
            paymentConfig.setInitial(5);
            paymentConfig.setMaximum(8);
            paymentConfig.setTarget(Duration.ofMillis(250));
            var payment = factory.apply(paymentConfig);
            var buy = factory.apply(config("seckill-buy", "enforce"));
            var claim = factory.apply(config("coupon-claim", "enforce"));
            var read = factory.apply(config("seckill-read", "enforce"));
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();
            var reserveUsed = registry.get("mall.gateway.payment.reserve.used").counter();
            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 4; i++) {
                    var req = confirmedPayment("/api/orders/" + i + "/pay-confirmed", "10" + i);
                    held.add(payment.filter(req, current -> Mono.never()).subscribe());
                    assertNull(req.getResponse().getStatusCode());
                }
                assertEquals(75.0, share.value());
                var deferredBuy = send(buy, "/api/seckill/3/buy");
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, deferredBuy.getResponse().getStatusCode());
                assertEquals("payment_pressure", deferredBuy.getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));
                assertTrue(deferredBuy.getResponse().getBodyAsString().block().contains("NOT_FORWARDED"));
                var deferredClaim = send(claim, "/api/coupon/claim/1/requests");
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, deferredClaim.getResponse().getStatusCode());
                assertNull(send(read, "/api/seckill/result").getResponse().getStatusCode());

                var fifth = confirmedPayment("/api/orders/5/pay-confirmed", "105");
                held.add(payment.filter(fifth, current -> Mono.never()).subscribe());
                assertNull(fifth.getResponse().getStatusCode());
                assertEquals(50.0, share.value());
                assertEquals(0.0, reserveUsed.count());

                var sixth = confirmedPayment("/api/orders/6/pay-confirmed?receiptVersion=2", "106");
                held.add(payment.filter(sixth, current -> Mono.never()).subscribe());
                assertNull(sixth.getResponse().getStatusCode());
                assertEquals(25.0, share.value());
                assertEquals(1.0, reserveUsed.count());

                var overflow = confirmedPayment("/api/orders/7/pay-confirmed", "107");
                var forwarded = new AtomicInteger();
                payment.filter(overflow, current -> {
                    forwarded.incrementAndGet();
                    return Mono.empty();
                }).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, overflow.getResponse().getStatusCode());
                assertEquals(0, forwarded.get());
                assertEquals(1.0, reserveUsed.count());
                assertEquals(1.0, registry.get("mall.gateway.adaptive.rejected")
                        .tag("route", PAY).tag("reason", "concurrency").counter().count());
                assertEquals(1.0, registry.get("mall.gateway.adaptive.saturated")
                        .tag("route", PAY).tag("scope", "route").counter().count());
            } finally {
                held.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
            assertEquals(100.0, share.value());

            for (int wave = 0; wave < 4; wave++) {
                var gates = new ArrayList<Sinks.Empty<Void>>();
                for (int i = 0; i < 5; i++) {
                    var gate = Sinks.<Void>empty();
                    gates.add(gate);
                    var req = confirmedPayment("/api/orders/" + (20 + wave * 5 + i) + "/pay-confirmed", "20" + i);
                    payment.filter(req, current -> gate.asMono()).subscribe();
                }
                clock.add(Duration.ofMillis(300));
                gates.forEach(Sinks.Empty::tryEmitEmpty);
            }
            assertEquals(75.0, share.value());
            var midWindowBuy = send(buy, "/api/seckill/3/buy", "2");
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, midWindowBuy.getResponse().getStatusCode());
            assertEquals("payment_pressure", midWindowBuy.getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));

            clock.add(Duration.ofSeconds(1));
            assertEquals(5.0, registry.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
            assertEquals(75.0, share.value());
            var slowShed = send(buy, "/api/seckill/3/buy");
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, slowShed.getResponse().getStatusCode());
            assertEquals("payment_pressure", slowShed.getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));

            var jitterHeld = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 6; i++) {
                    var req = confirmedPayment("/api/orders/5" + i + "/pay-confirmed", "50" + i);
                    jitterHeld.add(payment.filter(req, current -> Mono.never()).subscribe());
                    assertNull(req.getResponse().getStatusCode());
                }
                assertEquals(2.0, reserveUsed.count());
            } finally {
                jitterHeld.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
        } finally {
            registry.close();
        }
    }

    @Test
    void paymentReserveRequiresAuthenticatedConfirmedRouteAndModeEnforce() {
        for (String mode : new String[]{"off", "shadow", "enforce"}) {
            var clock = new MockClock();
            var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
            try {
                var factory = factory(registry);
                if ("off".equals(mode)) {
                    factory.configurePriority("off");
                } else {
                    factory.installPriority(new PaymentPriority(mode, clock::monotonicTime, () -> 80));
                }
                var payConfig = config(PAY, "enforce");
                payConfig.setInitial(4);
                payConfig.setMaximum(6);
                var payment = factory.apply(payConfig);
                var reserveUsed = registry.get("mall.gateway.payment.reserve.used").counter();
                assertEquals(0.0, reserveUsed.count());

                var held = new ArrayList<Disposable>();
                try {
                    for (int i = 0; i < 4; i++) {
                        held.add(payment.filter(confirmedPayment("/api/orders/" + i + "/pay-confirmed", "1" + i),
                                current -> Mono.never()).subscribe());
                    }
                    var missingRoute = post("/api/orders/10/pay-confirmed", "10");
                    payment.filter(missingRoute, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, missingRoute.getResponse().getStatusCode());

                    var wrongRoute = withRoute(post("/api/orders/11/pay-confirmed", "11"), "order-route");
                    payment.filter(wrongRoute, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, wrongRoute.getResponse().getStatusCode());

                    var missingBuyer = withRoute(MockServerWebExchange.from(
                            MockServerHttpRequest.post("/api/orders/12/pay-confirmed").build()), "order-confirmed-pay-route");
                    payment.filter(missingBuyer, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, missingBuyer.getResponse().getStatusCode());

                    var invalidBuyer = confirmedPayment("/api/orders/13/pay-confirmed", "0");
                    payment.filter(invalidBuyer, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, invalidBuyer.getResponse().getStatusCode());

                    var wrongPath = confirmedPayment("/api/orders/14/cancel", "14");
                    payment.filter(wrongPath, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, wrongPath.getResponse().getStatusCode());

                    var wrongMethod = withRoute(MockServerWebExchange.from(
                            MockServerHttpRequest.get("/api/orders/15/pay-confirmed").header("X-User-Id", "15").build()),
                            "order-confirmed-pay-route");
                    payment.filter(wrongMethod, current -> Mono.empty()).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, wrongMethod.getResponse().getStatusCode());
                    assertEquals(0.0, reserveUsed.count());

                    var realPayment = confirmedPayment("/api/orders/16/pay-confirmed", "16");
                    var extra = payment.filter(realPayment, current -> Mono.never()).subscribe();
                    held.add(extra);
                    if ("enforce".equals(mode)) {
                        assertNull(realPayment.getResponse().getStatusCode());
                        assertEquals(1.0, reserveUsed.count());
                        assertEquals(5.0, registry.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
                    } else {
                        assertEquals(HttpStatus.TOO_MANY_REQUESTS, realPayment.getResponse().getStatusCode());
                        assertEquals(0.0, reserveUsed.count());
                        assertEquals(4.0, registry.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
                    }
                } finally {
                    held.forEach(Disposable::dispose);
                }
                assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void paymentReserveRespectsHardCapErrorsTimeoutsAndRecoversAfterLowTraffic() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.installPriority(new PaymentPriority("enforce", clock::monotonicTime, () -> 80));
            var hardCapConfig = config(PAY, "enforce");
            hardCapConfig.setInitial(4);
            hardCapConfig.setMaximum(4);
            var hardCapPayment = factory.apply(hardCapConfig);
            var reserveUsed = registry.get("mall.gateway.payment.reserve.used").counter();
            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 4; i++) {
                    held.add(hardCapPayment.filter(confirmedPayment("/api/orders/" + i + "/pay-confirmed", "1" + i),
                            current -> Mono.never()).subscribe());
                }
                var capped = confirmedPayment("/api/orders/5/pay-confirmed", "15");
                hardCapPayment.filter(capped, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, capped.getResponse().getStatusCode());
                assertEquals(0.0, reserveUsed.count());
            } finally {
                held.forEach(Disposable::dispose);
            }
        } finally {
            registry.close();
        }

        var clock2 = new MockClock();
        var registry2 = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock2);
        try {
            var factory = factory(registry2);
            factory.installPriority(new PaymentPriority("enforce", clock2::monotonicTime, () -> 80));
            var payConfig = config(PAY, "enforce");
            payConfig.setMinimum(2);
            payConfig.setInitial(4);
            payConfig.setMaximum(6);
            payConfig.setWindow(Duration.ofSeconds(2));
            var payment = factory.apply(payConfig);
            var reserveUsed = registry2.get("mall.gateway.payment.reserve.used").counter();
            var share = registry2.get("mall.gateway.payment.intake.percent").gauge();

            var timeoutReq = confirmedPayment("/api/orders/1/pay-confirmed", "1");
            timeoutReq.getAttributes().put(ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR,
                    new TimeoutException());
            payment.filter(timeoutReq, current -> {
                current.getResponse().setStatusCode(HttpStatus.GATEWAY_TIMEOUT);
                return Mono.empty();
            }).block();

            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 4; i++) {
                    held.add(payment.filter(confirmedPayment("/api/orders/" + (10 + i) + "/pay-confirmed", "1" + i),
                            current -> Mono.never()).subscribe());
                }
                var blockedByError = confirmedPayment("/api/orders/20/pay-confirmed", "20");
                payment.filter(blockedByError, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, blockedByError.getResponse().getStatusCode());
                assertEquals(0.0, reserveUsed.count());
            } finally {
                held.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry2.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());

            for (int i = 0; i < 100; i++) {
                payment.filter(confirmedPayment("/api/orders/" + (100 + i) + "/pay-confirmed", "1"), current -> {
                    current.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            clock2.add(Duration.ofSeconds(2));
            assertEquals(3.0, registry2.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
            assertEquals(75.0, share.value());

            var cutHeld = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 3; i++) {
                    cutHeld.add(payment.filter(confirmedPayment("/api/orders/25" + i + "/pay-confirmed", "25" + i),
                            current -> Mono.never()).subscribe());
                }
                var blockedByCut = confirmedPayment("/api/orders/260/pay-confirmed", "260");
                payment.filter(blockedByCut, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, blockedByCut.getResponse().getStatusCode());
                assertEquals(0.0, reserveUsed.count());
            } finally {
                cutHeld.forEach(Disposable::dispose);
            }

            for (int window = 0; window < 3; window++) {
                payment.filter(confirmedPayment("/api/orders/30" + window + "/pay-confirmed", "30"), current -> {
                    clock2.add(Duration.ofMillis(10));
                    return Mono.empty();
                }).block();
                clock2.add(Duration.ofSeconds(2));
            }
            assertEquals(4.0, registry2.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
            assertEquals(100.0, share.value());

            var recoveredHeld = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 5; i++) {
                    var req = confirmedPayment("/api/orders/40" + i + "/pay-confirmed", "40" + i);
                    recoveredHeld.add(payment.filter(req, current -> Mono.never()).subscribe());
                    assertNull(req.getResponse().getStatusCode());
                }
                assertEquals(1.0, reserveUsed.count());
            } finally {
                recoveredHeld.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry2.get("mall.gateway.adaptive.inflight").tag("route", PAY).gauge().value());
        } finally {
            registry2.close();
        }
    }

    @Test
    void lowConcurrencySlowSamplesDoNotShedWhileTransitionPairingAndAcuteErrorsHold() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.installPriority(new PaymentPriority("enforce", clock::monotonicTime, () -> 80));
            var paymentConfig = config(PAY, "enforce");
            paymentConfig.setInitial(32);
            paymentConfig.setMaximum(64);
            paymentConfig.setTarget(Duration.ofMillis(250));
            var payment = factory.apply(paymentConfig);
            var buy = factory.apply(config("seckill-buy", "enforce"));
            var claim = factory.apply(config("coupon-claim", "enforce"));
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();
            var reserveUsed = registry.get("mall.gateway.payment.reserve.used").counter();

            for (int wave = 0; wave < 4; wave++) {
                var gates = new ArrayList<Sinks.Empty<Void>>();
                for (int i = 0; i < 10; i++) {
                    var gate = Sinks.<Void>empty();
                    gates.add(gate);
                    var req = confirmedPayment("/api/orders/" + (wave * 10 + i) + "/pay-confirmed", "10" + i);
                    payment.filter(req, current -> gate.asMono()).subscribe();
                }
                clock.add(Duration.ofMillis(300));
                gates.forEach(Sinks.Empty::tryEmitEmpty);
            }
            assertEquals(100.0, share.value());
            assertEquals(0.0, reserveUsed.count());
            assertNull(send(buy, "/api/seckill/3/buy", "10").getResponse().getStatusCode());
            assertNull(send(claim, "/api/coupon/claim/1/requests", "10").getResponse().getStatusCode());

            for (int wave = 0; wave < 6; wave++) {
                var gates = new ArrayList<Sinks.Empty<Void>>();
                for (int i = 0; i < 10; i++) {
                    var gate = Sinks.<Void>empty();
                    gates.add(gate);
                    var req = confirmedPayment("/api/orders/" + (100 + wave * 10 + i) + "/pay-confirmed", "20" + i);
                    payment.filter(req, current -> gate.asMono()).subscribe();
                }
                clock.add(Duration.ofMillis(100));
                gates.forEach(Sinks.Empty::tryEmitEmpty);
            }
            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy", "11").getResponse().getStatusCode());
            assertNull(send(claim, "/api/coupon/claim/1/requests", "11").getResponse().getStatusCode());

            clock.add(Duration.ofSeconds(1));
            assertEquals(32.0, registry.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy", "12").getResponse().getStatusCode());
            assertNull(send(claim, "/api/coupon/claim/1/requests", "12").getResponse().getStatusCode());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "seckill-buy").tag("reason", "payment_pressure").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "coupon-claim").tag("reason", "payment_pressure").counter().count());

            assertNull(send(claim, "/api/coupon/claim/1/requests", "20").getResponse().getStatusCode());
            assertNull(send(buy, "/api/seckill/3/buy", "21").getResponse().getStatusCode());
            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 26; i++) {
                    var req = confirmedPayment("/api/orders/" + (200 + i) + "/pay-confirmed", "30" + i);
                    held.add(payment.filter(req, current -> Mono.never()).subscribe());
                    assertNull(req.getResponse().getStatusCode());
                }
                assertEquals(75.0, share.value());
                assertNull(send(buy, "/api/seckill/3/buy", "20").getResponse().getStatusCode());
                assertNull(send(claim, "/api/coupon/claim/1/requests", "21").getResponse().getStatusCode());
                var freshBuy = send(buy, "/api/seckill/3/buy", "22").getResponse();
                var freshClaim = send(claim, "/api/coupon/claim/1/requests", "22").getResponse();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, freshBuy.getStatusCode());
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, freshClaim.getStatusCode());
                assertTrue(freshBuy.getBodyAsString().block().contains("NOT_FORWARDED"));
            } finally {
                held.forEach(Disposable::dispose);
            }
            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy", "22").getResponse().getStatusCode());

            for (int i = 0; i < 20; i++) {
                payment.filter(confirmedPayment("/api/orders/" + (300 + i) + "/pay-confirmed", "40" + i), current -> {
                    current.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            assertEquals(50.0, share.value());
            var acuteShed = send(buy, "/api/seckill/3/buy", "23").getResponse();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, acuteShed.getStatusCode());
            assertEquals("payment_pressure", acuteShed.getHeaders().getFirst("X-Mall-Admission-Reason"));
        } finally {
            registry.close();
        }
    }

    @Test
    void earlyIntakeRequiresEnforceAndFlagAndCountsOnlyAffectedDecisionsAcrossBothRoutes() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            var enabledGauge = registry.get("mall.gateway.payment.early.intake.enabled").gauge();
            var earlyCounter = registry.get("mall.gateway.payment.early.intake").counter();
            factory.configurePriority("off", true);
            assertEquals(0.0, enabledGauge.value());
            factory.configurePriority("shadow", true);
            assertEquals(0.0, enabledGauge.value());
            factory.configurePriority("enforce", false);
            assertEquals(0.0, enabledGauge.value());
            factory.configurePriority("enforce", true);
            assertEquals(1.0, enabledGauge.value());

            var drawn = new AtomicInteger(80);
            factory.installPriority(new PaymentPriority("enforce", true, clock::monotonicTime, drawn::get));
            var paymentConfig = config(PAY, "enforce");
            paymentConfig.setInitial(32);
            paymentConfig.setMaximum(128);
            paymentConfig.setTarget(Duration.ofMillis(250));
            var payment = factory.apply(paymentConfig);
            var buy = factory.apply(config("seckill-buy", "enforce"));
            var claim = factory.apply(config("coupon-claim", "enforce"));
            var read = factory.apply(config("seckill-read", "enforce"));
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();

            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy", "10").getResponse().getStatusCode());
            assertNull(send(claim, "/api/coupon/claim/1/requests", "10").getResponse().getStatusCode());
            assertEquals(0.0, earlyCounter.count());

            clock.add(Duration.ofSeconds(2));
            assertEquals(100.0, share.value());
            for (int i = 0; i < 18; i++) {
                var req = confirmedPayment("/api/orders/" + (100 + i) + "/pay-confirmed", "10" + i);
                payment.filter(req, current -> {
                    clock.add(Duration.ofMillis(20));
                    return Mono.empty();
                }).block();
            }
            var slowGates = new ArrayList<Sinks.Empty<Void>>();
            for (int i = 0; i < 2; i++) {
                var gate = Sinks.<Void>empty();
                slowGates.add(gate);
                var req = confirmedPayment("/api/orders/" + (200 + i) + "/pay-confirmed", "20" + i);
                payment.filter(req, current -> gate.asMono()).subscribe();
            }
            clock.add(Duration.ofMillis(600));
            slowGates.forEach(Sinks.Empty::tryEmitEmpty);
            assertEquals(75.0, share.value());

            var forgedHeader = MockServerWebExchange.from(MockServerHttpRequest.post("/api/seckill/3/buy")
                    .header("X-User-Id", "11")
                    .header("X-Mall-Admission-Reason", "bypass")
                    .build());
            buy.filter(forgedHeader, current -> Mono.empty()).block();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, forgedHeader.getResponse().getStatusCode());
            assertEquals("payment_pressure", forgedHeader.getResponse().getHeaders().getFirst("X-Mall-Admission-Reason"));
            assertTrue(forgedHeader.getResponse().getBodyAsString().block().contains("NOT_FORWARDED"));
            assertEquals(1.0, earlyCounter.count());

            var pairedClaim = send(claim, "/api/coupon/claim/1/requests", "11").getResponse();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, pairedClaim.getStatusCode());
            assertEquals("payment_pressure", pairedClaim.getHeaders().getFirst("X-Mall-Admission-Reason"));
            assertEquals(2.0, earlyCounter.count());

            assertNull(send(payment, "/api/orders/999/pay-confirmed", "11").getResponse().getStatusCode());
            assertNull(send(read, "/api/seckill/result", "11").getResponse().getStatusCode());
            assertFalse(PaymentPriority.isIntake("order-route"));
            assertFalse(PaymentPriority.isIntake("coupon-route"));

            drawn.set(60);
            assertNull(send(buy, "/api/seckill/3/buy", "12").getResponse().getStatusCode());
            assertNull(send(claim, "/api/coupon/claim/1/requests", "12").getResponse().getStatusCode());
            assertEquals(2.0, earlyCounter.count());

            clock.add(Duration.ofSeconds(2));
            assertEquals(100.0, share.value());
            assertNull(send(buy, "/api/seckill/3/buy", "11").getResponse().getStatusCode());
            assertEquals(2.0, earlyCounter.count());
        } finally {
            registry.close();
        }
    }

    @Test
    void earlyIntakeDoesNotCountBaselineDeferralsOrShadowModeDecisions() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            var drawn = new AtomicInteger(80);
            factory.installPriority(new PaymentPriority("enforce", true, clock::monotonicTime, drawn::get));
            var paymentConfig = config(PAY, "enforce");
            paymentConfig.setInitial(32);
            paymentConfig.setMaximum(128);
            paymentConfig.setTarget(Duration.ofMillis(250));
            var payment = factory.apply(paymentConfig);
            var buy = factory.apply(config("seckill-buy", "enforce"));
            var shadowClaim = factory.apply(config("coupon-claim", "shadow"));
            var earlyCounter = registry.get("mall.gateway.payment.early.intake").counter();
            var share = registry.get("mall.gateway.payment.intake.percent").gauge();

            for (int i = 0; i < 100; i++) {
                var req = confirmedPayment("/api/orders/" + (500 + i) + "/pay-confirmed", "50" + i);
                payment.filter(req, current -> {
                    current.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            clock.add(Duration.ofSeconds(2));
            assertEquals(25.0, registry.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge().value());
            assertEquals(50.0, share.value());

            drawn.set(80);
            var baselineShed = send(buy, "/api/seckill/3/buy", "30").getResponse();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, baselineShed.getStatusCode());
            assertEquals(0.0, earlyCounter.count());

            drawn.set(60);
            var earlyShed = send(buy, "/api/seckill/3/buy", "31").getResponse();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, earlyShed.getStatusCode());
            assertEquals(1.0, earlyCounter.count());

            assertNull(send(shadowClaim, "/api/coupon/claim/1/requests", "32").getResponse().getStatusCode());
            assertEquals(1.0, earlyCounter.count());
        } finally {
            registry.close();
        }
    }

    @Test
    void reserveDeniedCounterAttributesZeroReserveUsageOnUrgentCutAndSevereLatency() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = factory(registry);
            factory.installPriority(new PaymentPriority("enforce", true, clock::monotonicTime, () -> 80));
            var paymentConfig = config(PAY, "enforce");
            paymentConfig.setMinimum(4);
            paymentConfig.setInitial(32);
            paymentConfig.setMaximum(128);
            paymentConfig.setWindow(Duration.ofSeconds(2));
            paymentConfig.setTarget(Duration.ofMillis(250));
            var payment = factory.apply(paymentConfig);
            var reserveUsed = registry.get("mall.gateway.payment.reserve.used").counter();
            var urgentDenied = registry.get("mall.gateway.payment.reserve.denied")
                    .tag("reason", "urgent_cut").counter();
            var severeDenied = registry.get("mall.gateway.payment.reserve.denied")
                    .tag("reason", "severe_latency").counter();

            var slowReq = confirmedPayment("/api/orders/1/pay-confirmed", "1");
            payment.filter(slowReq, current -> {
                clock.add(Duration.ofMillis(600));
                return Mono.empty();
            }).block();
            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 32; i++) {
                    held.add(payment.filter(confirmedPayment("/api/orders/" + (10 + i) + "/pay-confirmed", "10" + i),
                            current -> Mono.never()).subscribe());
                }
                var blockedSevere = confirmedPayment("/api/orders/90/pay-confirmed", "90");
                payment.filter(blockedSevere, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, blockedSevere.getResponse().getStatusCode());
                assertEquals(0.0, reserveUsed.count());
                assertEquals(1.0, severeDenied.count());

                var unauth = post("/api/orders/91/pay-confirmed", "91");
                payment.filter(unauth, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, unauth.getResponse().getStatusCode());
                assertEquals(1.0, severeDenied.count());
            } finally {
                held.forEach(Disposable::dispose);
            }

            clock.add(Duration.ofSeconds(2));
            var limitGauge = registry.get("mall.gateway.adaptive.limit").tag("route", PAY).gauge();
            assertEquals(32.0, limitGauge.value());
            int[] waveSizes = {26, 20, 20};
            double[] expectedLimits = {25.0, 20.0, 16.0};
            for (int cut = 0; cut < waveSizes.length; cut++) {
                var gates = new ArrayList<Sinks.Empty<Void>>();
                for (int i = 0; i < waveSizes[cut]; i++) {
                    var gate = Sinks.<Void>empty();
                    gates.add(gate);
                    var req = confirmedPayment("/api/orders/" + (1000 + cut * 100 + i) + "/pay-confirmed", "7" + i);
                    payment.filter(req, current -> gate.asMono()).subscribe();
                }
                clock.add(Duration.ofMillis(600));
                gates.forEach(Sinks.Empty::tryEmitEmpty);
                clock.add(Duration.ofSeconds(2));
                assertEquals(expectedLimits[cut], limitGauge.value());
            }

            var cutHeld = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 16; i++) {
                    cutHeld.add(payment.filter(confirmedPayment("/api/orders/" + (2000 + i) + "/pay-confirmed", "80" + i),
                            current -> Mono.never()).subscribe());
                }
                var blockedUrgent = confirmedPayment("/api/orders/2099/pay-confirmed", "899");
                payment.filter(blockedUrgent, current -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, blockedUrgent.getResponse().getStatusCode());
                assertEquals(0.0, reserveUsed.count());
                assertEquals(1.0, urgentDenied.count());
            } finally {
                cutHeld.forEach(Disposable::dispose);
            }
        } finally {
            registry.close();
        }
    }

    private static MockServerWebExchange confirmedPayment(String path, String buyer) {
        return withRoute(post(path, buyer), "order-confirmed-pay-route");
    }

    private static MockServerWebExchange withRoute(MockServerWebExchange exchange, String id) {
        exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                Route.async().id(id).uri("http://localhost").predicate(ignored -> true).build());
        return exchange;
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
        return send(filter, path, "1");
    }

    private static MockServerWebExchange send(GatewayFilter filter, String path, String buyer) {
        var exchange = post(path, buyer);
        filter.filter(exchange, current -> Mono.empty()).block();
        return exchange;
    }
}
