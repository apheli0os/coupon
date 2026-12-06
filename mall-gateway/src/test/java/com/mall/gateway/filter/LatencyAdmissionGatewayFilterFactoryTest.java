package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
                buy.filter(backlogged, exchange -> Mono.empty()).block();
                assertEquals(HttpStatus.SERVICE_UNAVAILABLE, backlogged.getResponse().getStatusCode());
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
    void receiptAndResultRoutePrecedesGeneralSeckillAndUsesAnIndependentCircuitBreaker() throws Exception {
        var yaml = new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
        String routes = "spring.cloud.gateway.routes";
        String buy = routes + "[3]";
        String read = routes + "[4]";
        assertEquals("seckill-buy-route", yaml.getProperty(buy + ".id"));
        assertEquals("seckillBuyCb", yaml.getProperty(buy + ".filters[2].args.name"));
        assertEquals("seckill-read-route", yaml.getProperty(read + ".id"));
        assertEquals("Path=/api/seckill/*/receipt, /api/seckill/result", yaml.getProperty(read + ".predicates[0]"));
        assertEquals("Method=GET", yaml.getProperty(read + ".predicates[1]"));
        assertEquals("seckillReadCb", yaml.getProperty(read + ".filters[1].args.name"));
        assertEquals(false, yaml.getProperty(read + ".filters[0].args.checkBacklog"));
        assertEquals("seckill-route", yaml.getProperty(routes + "[5].id"));
    }

    @ParameterizedTest
    @CsvSource({
        "ON_COMPLETE, 200, , SUCCESS",
        "ON_COMPLETE, 201, 0, SUCCESS",
        "ON_COMPLETE, , , SUCCESS",
        "ON_COMPLETE, 200, 500, FAILURE",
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
