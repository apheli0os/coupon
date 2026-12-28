package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LatencyAdmissionGatewayFilterFactoryTest {

    @Test
    void policyGaugeReflectsTheLatestConfigurationForTheRoute() {
        var registry = new SimpleMeterRegistry();
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var protectedRoute = new LatencyAdmissionGatewayFilterFactory.Config();
            protectedRoute.setMetricTag("seckill-buy");
            factory.apply(protectedRoute);
            var gauge = registry.get("mall.gateway.adaptive.enforcing").tag("route", "seckill-buy").gauge();
            assertEquals(1.0, gauge.value());
            var rawRoute = new LatencyAdmissionGatewayFilterFactory.Config();
            rawRoute.setMetricTag("seckill-buy");
            rawRoute.setEnabled(false);
            factory.apply(rawRoute);
            assertEquals(0.0, gauge.value());
        } finally {
            registry.close();
        }
    }

    @Test
    void aClaimRefusalKeepsThePermitSnapshotAfterRequestsDrain() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = new LatencyAdmissionGatewayFilterFactory.Config();
            config.setMetricTag("coupon-claim");
            config.setMinimum(1);
            config.setInitial(2);
            config.setMaximum(4);
            var admission = factory.apply(config);
            assertTrue(Double.isNaN(lastSaturation(registry, "limit")));
            admission.filter(get("/claim"), exchange -> {
                clock.add(Duration.ofMillis(20));
                return Mono.empty();
            }).block();
            var first = admission.filter(get("/claim"), exchange -> Mono.never()).subscribe();
            var second = admission.filter(get("/claim"), exchange -> Mono.never()).subscribe();
            var rejected = get("/claim");
            admission.filter(rejected, exchange -> Mono.error(new AssertionError("forwarded"))).block();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, rejected.getResponse().getStatusCode());
            first.dispose();
            second.dispose();
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").gauge().value());
            assertEquals(2.0, lastSaturation(registry, "limit"));
            assertEquals(2.0, lastSaturation(registry, "inflight"));
            assertEquals(4.0, lastSaturation(registry, "maximum"));
            assertEquals(1.0, lastSaturation(registry, "successes"));
            assertEquals(0.0, lastSaturation(registry, "failures"));
            assertEquals(0.0, lastSaturation(registry, "slow"));
            assertEquals(0.0, lastSaturation(registry, "moderate"));
            assertEquals(1.0, lastSaturation(registry, "completed_peak"));
            assertEquals(20.0, lastSaturation(registry, "mean_ms"));
            assertEquals(20.0, lastSaturation(registry, "window_ms"));
        } finally {
            registry.close();
        }
    }

    @Test
    void claimOnlyWaitForExistingPermitForwardsOnceAndReleasesOnCompletion() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            factory.configureClaimWait(48);
            var config = new LatencyAdmissionGatewayFilterFactory.Config();
            config.setMetricTag("coupon-claim");
            config.setMinimum(1);
            config.setInitial(1);
            config.setMaximum(1);
            var filter = factory.apply(config);
            for (int i = 0; i < 25; i++) {
                filter.filter(get("/claim"), exchange -> Mono.empty()).block();
            }
            var active = filter.filter(get("/claim"), exchange -> Mono.never()).subscribe();
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            var result = filter.filter(get("/claim"), exchange -> {
                calls.incrementAndGet();
                return Mono.empty();
            }).toFuture();
            assertEquals(1.0, registry.get("mall.gateway.claim.wait.pending").gauge().value());
            active.dispose();
            result.orTimeout(3, TimeUnit.SECONDS).join();
            assertEquals(1, calls.get());
            assertEquals(0.0, registry.get("mall.gateway.claim.wait.pending").gauge().value());
            assertEquals(1.0, registry.get("mall.gateway.claim.wait.events").tag("outcome", "admitted").functionCounter().count());
        } finally {
            registry.close();
        }
    }

    private static double lastSaturation(SimpleMeterRegistry registry, String field) {
        return registry.get("mall.gateway.adaptive.last.saturation").tag("route", "coupon-claim")
                .tag("field", field).gauge().value();
    }

    @Test
    void aCancelledRequestReleasesItsSlotWithoutBlockingOtherPaths() {
        var registry = new SimpleMeterRegistry();
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = new LatencyAdmissionGatewayFilterFactory.Config();
            config.setInitial(1);
            config.setMinimum(1);
            config.setOnlyGetPath("/api/orders/admin");
            var admission = factory.apply(config);

            Disposable inFlight = admission.filter(get("/api/orders/admin"), exchange -> Mono.never()).subscribe();
            var rejected = get("/api/orders/admin");
            admission.filter(rejected, exchange -> Mono.empty()).block();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, rejected.getResponse().getStatusCode());

            var other = get("/api/orders/one");
            admission.filter(other, exchange -> Mono.empty()).block();
            assertNull(other.getResponse().getStatusCode());

            inFlight.dispose();
            var admitted = get("/api/orders/admin");
            admission.filter(admitted, exchange -> Mono.empty()).block();
            assertNull(admitted.getResponse().getStatusCode());
        } finally {
            registry.close();
        }
    }

    @Test
    void hotActivityFailuresSaturationAndKafkaBacklogDoNotConsumeTheReadBudget() {
        var registry = new SimpleMeterRegistry();
        try {
            KafkaBacklogGuard guard = mock(KafkaBacklogGuard.class);
            when(guard.admitting()).thenReturn(true);
            var beans = new StaticListableBeanFactory();
            beans.addBean("backlog", guard);
            var factory = new LatencyAdmissionGatewayFilterFactory(registry, beans.getBeanProvider(KafkaBacklogGuard.class));
            var buyConfig = buyConfig();
            buyConfig.setCheckBacklog(true);
            var buy = factory.apply(buyConfig);
            var readConfig = new LatencyAdmissionGatewayFilterFactory.Config();
            readConfig.setMetricTag("seckill-read");
            var read = factory.apply(readConfig);

            for (int number = 0; number < 100; number++) {
                var failure = buy("/api/seckill/42/buy");
                buy.filter(failure, exchange -> {
                    exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            Disposable first = buy.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe();
            Disposable second = buy.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe();
            try {
                var hot = buy("/api/seckill/00042/buy");
                buy.filter(hot, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, hot.getResponse().getStatusCode());
                var healthy = buy("/api/seckill/43/buy");
                buy.filter(healthy, exchange -> Mono.empty()).block();
                assertNull(healthy.getResponse().getStatusCode());

                when(guard.admitting()).thenReturn(false);
                var backlogged = buy("/api/seckill/43/buy");
                buy.filter(backlogged, exchange -> Mono.error(new AssertionError("Backlogged purchase forwarded"))).block();
                assertEquals(HttpStatus.SERVICE_UNAVAILABLE, backlogged.getResponse().getStatusCode());
                assertEquals("1", backlogged.getResponse().getHeaders().getFirst("Retry-After"));
                assertEquals("{\"code\":503,\"message\":\"订单处理暂时繁忙\",\"admission\":\"NOT_FORWARDED\"}",
                        backlogged.getResponse().getBodyAsString().block());
                for (String path : new String[]{"/api/seckill/42/receipt", "/api/seckill/result"}) {
                    var lookup = get(path);
                    read.filter(lookup, exchange -> Mono.empty()).block();
                    assertNull(lookup.getResponse().getStatusCode());
                }
                assertEquals(8.0, registry.get("mall.gateway.adaptive.limit").tag("route", "seckill-buy").gauge().value());
            } finally {
                first.dispose();
                second.dispose();
            }
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", "seckill-buy").gauge().value());
        } finally {
            registry.close();
        }
    }

    @Test
    void activityCacheRejectsInvalidIdsAndCannotEvictAnInFlightActivity() {
        var registry = new SimpleMeterRegistry();
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            var buy = factory.apply(config);
            var tracked = registry.get("mall.gateway.adaptive.activities").tag("route", "seckill-buy").gauge();
            for (String invalid : new String[]{"anything", "9223372036854775808", "00000000000000000001"}) {
                var exchange = buy("/api/seckill/" + invalid + "/buy");
                buy.filter(exchange, request -> Mono.empty()).block();
                assertEquals(HttpStatus.BAD_REQUEST, exchange.getResponse().getStatusCode());
            }
            assertEquals(0.0, tracked.value());

            Disposable first = buy.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe();
            Disposable second = buy.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe();
            try {
                for (int id = 100; id < 1_225; id++) {
                    var exchange = buy("/api/seckill/" + id + "/buy");
                    buy.filter(exchange, request -> Mono.empty()).block();
                    assertNull(exchange.getResponse().getStatusCode());
                }
                assertTrue(tracked.value() <= 1_025);
                var hot = buy("/api/seckill/42/buy");
                factory.apply(config).filter(hot, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, hot.getResponse().getStatusCode());
            } finally {
                first.dispose();
                second.dispose();
            }
        } finally {
            registry.close();
        }
    }

    @Test
    void singleActivityPressureDoesNotAlsoCutSiblingBudget() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            config.setActivityInitial(5);
            config.setActivityMaximum(6);
            config.setWindow(Duration.ofSeconds(2));
            var filter = factory.apply(config);
            for (int i = 0; i < 100; i++) {
                filter.filter(buy("/api/seckill/42/buy"), exchange -> {
                    exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                    return Mono.empty();
                }).block();
            }
            clock.add(Duration.ofSeconds(2));
            assertEquals(8.0, registry.get("mall.gateway.adaptive.limit").gauge().value());
            var held = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 4; i++) {
                    held.add(filter.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe());
                }
                var hot = buy("/api/seckill/42/buy");
                filter.filter(hot, exchange -> Mono.error(new AssertionError())).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, hot.getResponse().getStatusCode());
                for (int i = 0; i < 4; i++) {
                    held.add(filter.filter(buy("/api/seckill/43/buy"), exchange -> Mono.never()).subscribe());
                }
                assertEquals(8.0, registry.get("mall.gateway.adaptive.inflight").gauge().value());
            } finally {
                held.forEach(Disposable::dispose);
            }
        } finally {
            registry.close();
        }
    }

    @Test
    void shadowCountsEachWouldRejectOnceAndKeepsHardLimitsAndBacklogProtection() {
        var registry = new SimpleMeterRegistry();
        try {
            KafkaBacklogGuard guard = mock(KafkaBacklogGuard.class);
            when(guard.admitting()).thenReturn(true);
            var beans = new StaticListableBeanFactory();
            beans.addBean("guard", guard);
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    beans.getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            config.setMode("shadow");
            config.setCheckBacklog(true);
            config.setMinimum(2);
            config.setInitial(3);
            config.setMaximum(5);
            config.setActivityInitial(2);
            config.setActivityMaximum(4);
            var filter = factory.apply(config);
            assertEquals(1.0, registry.get("mall.gateway.adaptive.mode").tag("mode", "shadow").gauge().value());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.enforcing").gauge().value());
            var held = new ArrayList<Disposable>();
            try {
                for (int id : new int[]{42, 42, 42, 42, 43}) {
                    var request = buy("/api/seckill/" + id + "/buy");
                    held.add(filter.filter(request, exchange -> Mono.never()).subscribe());
                    assertNull(request.getResponse().getStatusCode());
                }
                assertEquals(5.0, registry.get("mall.gateway.adaptive.inflight").gauge().value());
                for (int id : new int[]{42, 44}) {
                    var request = buy("/api/seckill/" + id + "/buy");
                    filter.filter(request, exchange -> Mono.error(new AssertionError())).block();
                    assertEquals(HttpStatus.TOO_MANY_REQUESTS, request.getResponse().getStatusCode());
                }
            } finally {
                held.forEach(Disposable::dispose);
            }
            assertEquals(2.0, registry.get("mall.gateway.adaptive.would.reject").tag("scope", "activity").counter().count());
            assertEquals(1.0, registry.get("mall.gateway.adaptive.would.reject").tag("scope", "route").counter().count());
            assertEquals(2.0, registry.get("mall.gateway.adaptive.rejected").tag("reason", "concurrency").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").gauge().value());
            when(guard.admitting()).thenReturn(false);
            var blocked = buy("/api/seckill/42/buy");
            filter.filter(blocked, exchange -> Mono.error(new AssertionError())).block();
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, blocked.getResponse().getStatusCode());
            assertEquals(1.0, registry.get("mall.gateway.adaptive.rejected").tag("reason", "backlog").counter().count());
            config.setMode("disabled");
            assertThrows(IllegalArgumentException.class, () -> factory.apply(config));
        } finally {
            registry.close();
        }
    }

    @Test
    void sharedWriteBudgetTracksDownstreamRejectionsAndLeavesRoomForAnotherActivity() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            config.setInitial(6);
            config.setActivityInitial(5);
            config.setActivityMaximum(7);
            config.setWindow(Duration.ofSeconds(2));
            var filter = factory.apply(config);
            var limit = registry.get("mall.gateway.adaptive.limit").tag("route", "seckill-buy").gauge();
            assertEquals(6.0, limit.value());
            for (int i = 0; i < 100; i++) {
                var rejected = buy("/api/seckill/" + (100 + i) + "/buy");
                filter.filter(rejected, exchange -> {
                    exchange.getResponse().setStatusCode(HttpStatus.OK);
                    exchange.getResponse().getHeaders().set("X-Mall-Business-Code", "429");
                    return Mono.empty();
                }).block();
                assertEquals(HttpStatus.OK, rejected.getResponse().getStatusCode());
            }
            clock.add(Duration.ofSeconds(2));
            assertEquals(4.0, limit.value());
            var pending = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 3; i++) {
                    pending.add(filter.filter(buy("/api/seckill/42/buy"), exchange -> Mono.never()).subscribe());
                }
                var hot = buy("/api/seckill/42/buy");
                filter.filter(hot, exchange -> Mono.error(new AssertionError())).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, hot.getResponse().getStatusCode());
                var sibling = buy("/api/seckill/43/buy");
                pending.add(filter.filter(sibling, exchange -> Mono.never()).subscribe());
                assertNull(sibling.getResponse().getStatusCode());
                var overflow = buy("/api/seckill/44/buy");
                filter.filter(overflow, exchange -> Mono.error(new AssertionError())).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, overflow.getResponse().getStatusCode());
                for (String scope : new String[]{"activity", "route"}) {
                    assertEquals(1.0, registry.get("mall.gateway.adaptive.saturated").tag("scope", scope).counter().count());
                }
                assertEquals(2.0, registry.get("mall.gateway.adaptive.rejected").tag("reason", "concurrency").counter().count());
            } finally {
                pending.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").gauge().value());
        } finally {
            registry.close();
        }
    }

    @Test
    void activityRejectionsNameOnlyTheBindingLimitsAndNeverExposeBuyerOrActivityIds() {
        for (String cause : List.of("local", "reserve", "both")) {
            var registry = new SimpleMeterRegistry();
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            int local = cause.equals("reserve") ? 5 : 4;
            int route = cause.equals("local") ? 6 : 5;
            config.setInitial(route);
            config.setActivityInitial(local);
            config.setActivityMaximum(6);
            var filter = factory.apply(config);
            var pending = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 4; i++) {
                    pending.add(filter.filter(buy("/api/seckill/51352/buy"), exchange -> Mono.never()).subscribe());
                }
                var rejected = buy("/api/seckill/51352/buy");
                filter.filter(rejected, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, rejected.getResponse().getStatusCode());
            } finally {
                pending.forEach(Disposable::dispose);
            }
            var counts = registry.get("mall.gateway.adaptive.activity.rejected").functionCounters();
            assertEquals(3, counts.size());
            for (var counter : counts) {
                assertEquals(2, counter.getId().getTags().size());
                assertEquals("seckill-buy", counter.getId().getTag("route"));
                assertEquals(cause.equals(counter.getId().getTag("reason")) ? 1.0 : 0.0, counter.count());
            }
            assertEquals(4.0, registry.get("mall.gateway.adaptive.activity.last").tag("field", "held").gauge().value());
            assertEquals((double) local, registry.get("mall.gateway.adaptive.activity.last").tag("field", "local").gauge().value());
            assertEquals(route - 1.0, registry.get("mall.gateway.adaptive.activity.last").tag("field", "allowance").gauge().value());
            registry.close();
        }
    }

    @Test
    void exportsBoundedRejectionReasonsWithoutExposingTheLastActivity() {
        var registry = new io.micrometer.prometheus.PrometheusMeterRegistry(
                io.micrometer.prometheus.PrometheusConfig.DEFAULT);
        var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
        var filter = factory.apply(buyConfig());
        var one = filter.filter(buy("/api/seckill/1234567/buy"), ignored -> Mono.never()).subscribe();
        var two = filter.filter(buy("/api/seckill/1234567/buy"), ignored -> Mono.never()).subscribe();
        try {
            filter.filter(buy("/api/seckill/1234567/buy"), ignored -> Mono.empty()).block();
            var data = registry.scrape();
            assertTrue(data.contains("mall_gateway_adaptive_activity_rejected_total{reason=\"local\",route=\"seckill-buy\",} 1.0"));
            assertTrue(data.contains("mall_gateway_adaptive_activity_last{field=\"held\",route=\"seckill-buy\",} 2.0"));
            assertFalse(data.lines().filter(line -> line.startsWith("mall_gateway_adaptive_activity_"))
                    .anyMatch(line -> line.contains("1234567")));
        } finally {
            one.dispose();
            two.dispose();
            registry.close();
        }
    }

    @Test
    void explicitActivityPolicyReservesRouteCapacityForASibling() {
        var registry = new SimpleMeterRegistry();
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            config.setActivityMinimum(2);
            config.setActivityInitial(7);
            config.setActivityMaximum(7);
            var filter = factory.apply(config);
            var pending = new ArrayList<Disposable>();
            try {
                for (int i = 0; i < 7; i++) {
                    var hot = buy("/api/seckill/42/buy");
                    pending.add(filter.filter(hot, exchange -> Mono.never()).subscribe());
                    assertNull(hot.getResponse().getStatusCode());
                }
                var rejected = buy("/api/seckill/42/buy");
                filter.filter(rejected, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, rejected.getResponse().getStatusCode());

                var sibling = buy("/api/seckill/43/buy");
                pending.add(filter.filter(sibling, exchange -> Mono.never()).subscribe());
                assertNull(sibling.getResponse().getStatusCode());
                var routeSaturated = buy("/api/seckill/44/buy");
                filter.filter(routeSaturated, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.TOO_MANY_REQUESTS, routeSaturated.getResponse().getStatusCode());
            } finally {
                pending.forEach(Disposable::dispose);
            }
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight").tag("route", "seckill-buy").gauge().value());
        } finally {
            registry.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"1, 2, 8", "1, 2, 9", "3, 2, 7", "1, 7, 6", "-1, 2, 6"})
    void invalidActivityPolicyIsRejected(int minimum, int initial, int maximum) {
        var registry = new SimpleMeterRegistry();
        try {
            var factory = new LatencyAdmissionGatewayFilterFactory(registry,
                    new StaticListableBeanFactory().getBeanProvider(KafkaBacklogGuard.class));
            var config = buyConfig();
            config.setActivityMinimum(minimum);
            config.setActivityInitial(initial);
            config.setActivityMaximum(maximum);
            assertThrows(IllegalArgumentException.class, () -> factory.apply(config));
        } finally {
            registry.close();
        }
    }

    @Test
    void concurrentActivityChurnPreservesPermitsAndKeepsActiveLimitersResident() throws Exception {
        var policy = new AdaptiveConcurrencyLimiter.Policy(3, 3, 3, Duration.ofSeconds(2), 100, Duration.ofMillis(100));
        var activities = new LatencyAdmissionGatewayFilterFactory.ActivityLimiters(policy);
        var pinned = activities.tryAcquire(0);
        assertNotNull(pinned);
        var workers = Executors.newFixedThreadPool(12);
        var start = new CountDownLatch(1);
        var seen = ConcurrentHashMap.<AdaptiveConcurrencyLimiter>newKeySet();
        var completions = new ArrayList<Future<?>>();
        try {
            for (int index = 0; index < 12; index++) {
                int worker = index;
                completions.add(workers.submit(() -> {
                    start.await();
                    for (int cycle = 0; cycle < 3_000; cycle++) {
                        long id = switch (cycle % 3) {
                            case 0 -> 0;
                            case 1 -> 1;
                            default -> 2L + worker * 3_000L + cycle;
                        };
                        var permit = activities.tryAcquire(id);
                        if (permit == null) {
                            assertTrue(id <= 1);
                            continue;
                        }
                        try {
                            if (id == 0) {
                                assertSame(pinned, permit);
                            }
                            int inFlight = permit.inFlight();
                            assertTrue(inFlight > 0 && inFlight <= 3);
                            seen.add(permit);
                        } finally {
                            activities.complete(id, permit, 0, AdaptiveConcurrencyLimiter.Outcome.SUCCESS);
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (var completion : completions) {
                completion.get(20, TimeUnit.SECONDS);
            }
            assertEquals(1, pinned.inFlight());
        } finally {
            workers.shutdownNow();
            activities.complete(0, pinned, 0, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
        }
        assertTrue(seen.stream().allMatch(limiter -> limiter.inFlight() == 0));
        assertTrue(activities.tracked() <= 1024);
        var first = activities.tryAcquire(1);
        var second = activities.tryAcquire(1);
        var third = activities.tryAcquire(1);
        assertNotNull(first);
        assertSame(first, second);
        assertSame(first, third);
        assertNull(activities.tryAcquire(1));
        for (var permit : new AdaptiveConcurrencyLimiter[]{first, second, third}) {
            activities.complete(1, permit, 0, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
        }
        assertEquals(0, first.inFlight());
    }

    @Test
    void receiptAndResultRoutePrecedesGeneralSeckillAndUsesAnIndependentCircuitBreaker() throws Exception {
        var yaml = new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
        String routes = "spring.cloud.gateway.routes";
        String buy = routes + "[4]";
        String read = routes + "[5]";
        assertEquals("seckill-buy-route", yaml.getProperty(buy + ".id"));
        assertEquals("lb://mall-seckill-service", yaml.getProperty(buy + ".uri"));
        assertEquals("RequestRateLimiter", yaml.getProperty(buy + ".filters[0].name"));
        assertEquals("${GATEWAY_ADAPTIVE_MODE:enforce}", yaml.getProperty(buy + ".filters[1].args.mode"));
        String admission = buy + ".filters[1].args.";
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_INITIAL:96}", yaml.getProperty(admission + "initial"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_MAX:128}", yaml.getProperty(admission + "maximum"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_ACTIVITY_INITIAL:64}", yaml.getProperty(admission + "activityInitial"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_ACTIVITY_MAX:96}", yaml.getProperty(admission + "activityMaximum"));
        assertEquals("seckillBuyCb", yaml.getProperty(buy + ".filters[2].args.name"));
        assertEquals("seckill-read-route", yaml.getProperty(read + ".id"));
        assertEquals("lb://mall-seckill-query", yaml.getProperty(read + ".uri"));
        assertEquals("/actuator/health/queries",
                yaml.getProperty("spring.cloud.loadbalancer.clients.mall-seckill-query.health-check.path.default"));
        assertEquals("Path=/api/seckill/*/receipt, /api/seckill/result", yaml.getProperty(read + ".predicates[0]"));
        assertEquals("Method=GET", yaml.getProperty(read + ".predicates[1]"));
        assertEquals("seckillReadCb", yaml.getProperty(read + ".filters[1].args.name"));
        assertEquals(false, yaml.getProperty(read + ".filters[0].args.checkBacklog"));
        assertEquals("seckill-route", yaml.getProperty(routes + "[6].id"));
    }

    @ParameterizedTest
    @CsvSource({
        "ON_COMPLETE, 200, , SUCCESS",
        "ON_COMPLETE, 201, 0, SUCCESS",
        "ON_COMPLETE, , , SUCCESS",
        "ON_COMPLETE, 200, 500, FAILURE",
        "ON_COMPLETE, 200, 429, FAILURE",
        "ON_COMPLETE, 429, 429, FAILURE",
        "ON_COMPLETE, 200, 9002, FAILURE",
        "ON_COMPLETE, 200, 2004, NEUTRAL",
        "ON_COMPLETE, 200, 2005, NEUTRAL",
        "ON_COMPLETE, 200, 2006, NEUTRAL",
        "ON_COMPLETE, 200, 9001, NEUTRAL",
        "ON_COMPLETE, 200, 9003, NEUTRAL",
        "ON_COMPLETE, 302, , NEUTRAL",
        "ON_COMPLETE, 400, 500, NEUTRAL",
        "ON_COMPLETE, 429, , NEUTRAL",
        "ON_COMPLETE, 503, 2004, FAILURE",
        "ON_ERROR, 200, 0, FAILURE",
        "CANCEL, , , NEUTRAL",
        "CANCEL, 503, 9002, NEUTRAL"
    })
    void classifiesTerminalOutcomes(SignalType signal, Integer status, String businessCode,
                                   AdaptiveConcurrencyLimiter.Outcome expected) {
        var exchange = get("/api/orders/admin");
        if (status != null) {
            exchange.getResponse().setStatusCode(HttpStatusCode.valueOf(status));
        }
        if (businessCode != null) {
            exchange.getResponse().getHeaders().set("X-Mall-Business-Code", businessCode);
        }
        assertEquals(expected, LatencyAdmissionGatewayFilterFactory.outcome(exchange, signal));
    }

    @Test
    void circuitShortCircuitsCarryNoDownstreamLatencyEvidenceButRealFailuresDo() {
        var exchange = get("/api/orders/admin");
        exchange.getResponse().setStatusCode(HttpStatusCode.valueOf(503));
        var breaker = io.github.resilience4j.circuitbreaker.CircuitBreaker.ofDefaults("admin");
        breaker.transitionToOpenState();
        var key = org.springframework.cloud.gateway.support.ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR;
        exchange.getAttributes().put(key, io.github.resilience4j.circuitbreaker.CallNotPermittedException
                .createCallNotPermittedException(breaker));
        assertEquals(AdaptiveConcurrencyLimiter.Outcome.NEUTRAL,
                LatencyAdmissionGatewayFilterFactory.outcome(exchange, SignalType.ON_COMPLETE));
        exchange.getAttributes().put(key, new java.util.concurrent.TimeoutException());
        assertEquals(AdaptiveConcurrencyLimiter.Outcome.FAILURE,
                LatencyAdmissionGatewayFilterFactory.outcome(exchange, SignalType.ON_COMPLETE));
    }

    @Test
    void expensiveRoutesHaveIndependentBreakersBeforeGeneralRoutesAndRetainPerUserLimits() throws Exception {
        var yaml = new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
        String admin = "spring.cloud.gateway.routes[12]";
        assertEquals(-5, yaml.getProperty(admin + ".order"));
        assertEquals("Path=/api/orders/admin/**", yaml.getProperty(admin + ".predicates[0]"));
        assertEquals("orderAdminCb", yaml.getProperty(admin + ".filters[2].args.name"));
        assertEquals("orderServiceCb", yaml.getProperty("spring.cloud.gateway.routes[8].filters[1].args.name"));
        var prefixes = java.util.List.of("couponCatalog", "seckillCatalog", "orderExport");
        for (int i = 0; i < prefixes.size(); i++) {
            String route = "spring.cloud.gateway.routes[" + (9 + i) + "]";
            assertEquals(-10, yaml.getProperty(route + ".order"));
            assertEquals("RequestRateLimiter", yaml.getProperty(route + ".filters[0].name"));
            assertEquals("#{@userKeyResolver}", yaml.getProperty(route + ".filters[0].args.key-resolver"));
            assertEquals(prefixes.get(i) + "Cb", yaml.getProperty(route + ".filters[1].args.name"));
            if (i < 2) {
                assertEquals("Method=GET", yaml.getProperty(route + ".predicates[1]"));
            }
        }
    }

    private static MockServerWebExchange get(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path).build());
    }

    private static MockServerWebExchange buy(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.post(path).build());
    }

    private static LatencyAdmissionGatewayFilterFactory.Config buyConfig() {
        var config = new LatencyAdmissionGatewayFilterFactory.Config();
        config.setMetricTag("seckill-buy");
        config.setPerActivity(true);
        config.setInitial(8);
        config.setMaximum(8);
        return config;
    }
}
