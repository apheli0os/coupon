package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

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

    private static MockServerWebExchange get(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path).build());
    }
}
