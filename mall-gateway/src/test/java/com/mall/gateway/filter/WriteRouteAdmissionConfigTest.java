package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpStatus;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WriteRouteAdmissionConfigTest {

    @Test
    void couponClaimAndOrderConfirmedPayConfigureIndependentAdmissionBetweenLimiterAndBreaker() throws Exception {
        PropertySource<?> yaml = loadApplicationYaml();
        record ExpectedRoute(int index, String id, String metricTag, String enabledPlaceholder,
                             String initialPlaceholder, String maxPlaceholder,
                             String windowPlaceholder, String targetPlaceholder, String breaker) { }
        for (var route : List.of(
                new ExpectedRoute(
                        2,
                        "coupon-claim-route",
                        "coupon-claim",
                        "${GATEWAY_ADAPTIVE_COUPON_CLAIM_ENABLED:${GATEWAY_ADAPTIVE_ENABLED:true}}",
                        "${GATEWAY_ADAPTIVE_COUPON_CLAIM_INITIAL:64}",
                        "${GATEWAY_ADAPTIVE_COUPON_CLAIM_MAX:128}",
                        "${GATEWAY_ADAPTIVE_COUPON_CLAIM_WINDOW:2s}",
                        "${GATEWAY_ADAPTIVE_COUPON_CLAIM_TARGET:500ms}",
                        "couponClaimCb"),
                new ExpectedRoute(
                        7,
                        "order-confirmed-pay-route",
                        "order-confirmed-pay",
                        "${GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_ENABLED:${GATEWAY_ADAPTIVE_ENABLED:true}}",
                        "${GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_INITIAL:32}",
                        "${GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_MAX:128}",
                        "${GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_WINDOW:2s}",
                        "${GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_TARGET:250ms}",
                        "orderConfirmedPayCb"))) {
            String root = "spring.cloud.gateway.routes[" + route.index() + "]";
            assertEquals(route.id(), yaml.getProperty(root + ".id"));
            assertEquals("RequestRateLimiter", yaml.getProperty(root + ".filters[0].name"));
            assertEquals("LatencyAdmission", yaml.getProperty(root + ".filters[1].name"));
            assertEquals("CircuitBreaker", yaml.getProperty(root + ".filters[2].name"));
            assertEquals(route.breaker(), yaml.getProperty(root + ".filters[2].args.name"));

            String args = root + ".filters[1].args.";
            assertEquals(route.enabledPlaceholder(), yaml.getProperty(args + "enabled"));
            assertEquals(route.metricTag(), yaml.getProperty(args + "metricTag"));
            assertEquals("${GATEWAY_ADAPTIVE_MODE:enforce}", yaml.getProperty(args + "mode"));
            assertEquals(false, yaml.getProperty(args + "checkBacklog"));
            assertEquals(4, yaml.getProperty(args + "minimum"));
            assertEquals(route.initialPlaceholder(), yaml.getProperty(args + "initial"));
            assertEquals(route.maxPlaceholder(), yaml.getProperty(args + "maximum"));
            assertEquals(route.windowPlaceholder(), yaml.getProperty(args + "window"));
            assertEquals(route.targetPlaceholder(), yaml.getProperty(args + "target"));
        }
    }

    @Test
    void couponExpediteRouteRemainsWithoutLatencyAdmission() throws Exception {
        PropertySource<?> yaml = loadApplicationYaml();
        String root = "spring.cloud.gateway.routes[1]";
        assertEquals("coupon-expedite-route", yaml.getProperty(root + ".id"));
        assertEquals("Path=/api/coupon/claim/*/expedite", yaml.getProperty(root + ".predicates[0]"));
        assertEquals("Method=POST", yaml.getProperty(root + ".predicates[1]"));
        assertEquals("RequestRateLimiter", yaml.getProperty(root + ".filters[0].name"));
        assertEquals(3, yaml.getProperty(root + ".filters[0].args.redis-rate-limiter.replenishRate"));
        assertEquals(6, yaml.getProperty(root + ".filters[0].args.redis-rate-limiter.burstCapacity"));
        assertEquals("CircuitBreaker", yaml.getProperty(root + ".filters[1].name"));
        assertEquals("couponExpediteCb", yaml.getProperty(root + ".filters[1].args.name"));
        assertNull(yaml.getProperty(root + ".filters[2].name"));
    }

    @Test
    void seckillBuyRouteLowersDefaultsWhileKeepingExistingEnvBindingsWindowAndTarget() throws Exception {
        PropertySource<?> yaml = loadApplicationYaml();
        String root = "spring.cloud.gateway.routes[4]";
        assertEquals("seckill-buy-route", yaml.getProperty(root + ".id"));
        assertEquals("RequestRateLimiter", yaml.getProperty(root + ".filters[0].name"));
        assertEquals("LatencyAdmission", yaml.getProperty(root + ".filters[1].name"));
        assertEquals("CircuitBreaker", yaml.getProperty(root + ".filters[2].name"));

        String args = root + ".filters[1].args.";
        assertEquals("${GATEWAY_ADAPTIVE_ENABLED:true}", yaml.getProperty(args + "enabled"));
        assertEquals("seckill-buy", yaml.getProperty(args + "metricTag"));
        assertEquals("${GATEWAY_ADAPTIVE_MODE:enforce}", yaml.getProperty(args + "mode"));
        assertEquals("${GATEWAY_ADAPTIVE_KAFKA_POLICY:progressive}", yaml.getProperty("mall.gateway.adaptive.kafka.policy"));
        assertEquals(true, yaml.getProperty(args + "checkBacklog"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_PER_ACTIVITY:true}", yaml.getProperty(args + "perActivity"));
        assertEquals(4, yaml.getProperty(args + "minimum"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_INITIAL:96}", yaml.getProperty(args + "initial"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_MAX:128}", yaml.getProperty(args + "maximum"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_ACTIVITY_INITIAL:64}", yaml.getProperty(args + "activityInitial"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_ACTIVITY_MAX:96}", yaml.getProperty(args + "activityMaximum"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_WINDOW:2s}", yaml.getProperty(args + "window"));
        assertEquals("${GATEWAY_ADAPTIVE_SECKILL_TARGET:100ms}", yaml.getProperty(args + "target"));
    }

    @Test
    void adaptiveToggleSupportsGlobalFallbackAndIndependentOverrides() throws Exception {
        PropertySource<?> yaml = loadApplicationYaml();
        String claimEnabled = (String) yaml.getProperty("spring.cloud.gateway.routes[2].filters[1].args.enabled");
        String payEnabled = (String) yaml.getProperty("spring.cloud.gateway.routes[7].filters[1].args.enabled");

        var defaults = new MockEnvironment();
        assertEquals("true", defaults.resolvePlaceholders(claimEnabled));
        assertEquals("true", defaults.resolvePlaceholders(payEnabled));

        var globalDisabled = new MockEnvironment().withProperty("GATEWAY_ADAPTIVE_ENABLED", "false");
        assertEquals("false", globalDisabled.resolvePlaceholders(claimEnabled));
        assertEquals("false", globalDisabled.resolvePlaceholders(payEnabled));

        var claimOnlyDisabled = new MockEnvironment()
                .withProperty("GATEWAY_ADAPTIVE_ENABLED", "true")
                .withProperty("GATEWAY_ADAPTIVE_COUPON_CLAIM_ENABLED", "false");
        assertEquals("false", claimOnlyDisabled.resolvePlaceholders(claimEnabled));
        assertEquals("true", claimOnlyDisabled.resolvePlaceholders(payEnabled));

        var payOnlyEnabled = new MockEnvironment()
                .withProperty("GATEWAY_ADAPTIVE_ENABLED", "false")
                .withProperty("GATEWAY_ADAPTIVE_ORDER_CONFIRMED_PAY_ENABLED", "true");
        assertEquals("false", payOnlyEnabled.resolvePlaceholders(claimEnabled));
        assertEquals("true", payOnlyEnabled.resolvePlaceholders(payEnabled));
    }

    @Test
    void writeRoutesBypassKafkaBacklogStayIsolatedFromReadsAndPublishIndependentMetricTags() {
        var registry = new SimpleMeterRegistry();
        try {
            KafkaBacklogGuard guard = mock(KafkaBacklogGuard.class);
            when(guard.admitting()).thenReturn(false);
            var beans = new StaticListableBeanFactory();
            beans.addBean("backlog", guard);
            var factory = new LatencyAdmissionGatewayFilterFactory(
                    registry, beans.getBeanProvider(KafkaBacklogGuard.class));

            var claim = factory.apply(admission("coupon-claim", 1, 1, 500));
            var pay = factory.apply(admission("order-confirmed-pay", 1, 1, 250));
            var read = factory.apply(admission("seckill-read", 1, 1, 100));

            Disposable claimInFlight = claim.filter(
                    MockServerWebExchange.from(MockServerHttpRequest.post("/api/coupon/claim/10").build()),
                    exchange -> Mono.never()).subscribe();
            var saturatedClaim = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/api/coupon/claim/11").build());
            claim.filter(saturatedClaim, exchange -> Mono.empty()).block();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, saturatedClaim.getResponse().getStatusCode());

            var admittedPay = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/api/orders/100/pay-confirmed").build());
            pay.filter(admittedPay, exchange -> Mono.empty()).block();
            assertNull(admittedPay.getResponse().getStatusCode());

            var admittedRead = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/seckill/10/receipt").build());
            read.filter(admittedRead, exchange -> Mono.empty()).block();
            assertNull(admittedRead.getResponse().getStatusCode());

            assertEquals(1.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "coupon-claim").tag("reason", "concurrency").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "coupon-claim").tag("reason", "backlog").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "order-confirmed-pay").tag("reason", "concurrency").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "order-confirmed-pay").tag("reason", "backlog").counter().count());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.rejected")
                    .tag("route", "seckill-read").tag("reason", "concurrency").counter().count());

            assertEquals(1.0, registry.get("mall.gateway.adaptive.enforcing")
                    .tag("route", "coupon-claim").gauge().value());
            assertEquals(1.0, registry.get("mall.gateway.adaptive.enforcing")
                    .tag("route", "order-confirmed-pay").gauge().value());
            assertEquals(1.0, registry.get("mall.gateway.adaptive.enforcing")
                    .tag("route", "seckill-read").gauge().value());
            assertEquals(1.0, registry.get("mall.gateway.adaptive.inflight")
                    .tag("route", "coupon-claim").gauge().value());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight")
                    .tag("route", "order-confirmed-pay").gauge().value());
            assertEquals(0.0, registry.get("mall.gateway.adaptive.inflight")
                    .tag("route", "seckill-read").gauge().value());

            claimInFlight.dispose();
        } finally {
            registry.close();
        }
    }

    private static PropertySource<?> loadApplicationYaml() throws Exception {
        return new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
    }

    private static LatencyAdmissionGatewayFilterFactory.Config admission(
            String metricTag, int initial, int maximum, long targetMillis) {
        var config = new LatencyAdmissionGatewayFilterFactory.Config();
        config.setEnabled(true);
        config.setCheckBacklog(false);
        config.setMetricTag(metricTag);
        config.setMinimum(1);
        config.setInitial(initial);
        config.setMaximum(maximum);
        config.setWindow(Duration.ofSeconds(2));
        config.setTarget(Duration.ofMillis(targetMillis));
        return config;
    }
}
