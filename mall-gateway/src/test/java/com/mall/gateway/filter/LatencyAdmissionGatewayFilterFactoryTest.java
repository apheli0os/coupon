package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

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
}
