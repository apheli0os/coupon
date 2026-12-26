package com.mall.gateway.filter;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.factory.SpringCloudCircuitBreakerFilterFactory.CircuitBreakerStatusCodeException;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class OrderResultObservationTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final OrderResultObservation observer = new OrderResultObservation(metrics);

    @AfterEach
    void close() {
        metrics.close();
    }

    @Test
    void reasonsArePresentAtZeroThenCountOneResponseEvenWhenErrorsAreWrapped() {
        assertTrue(observer.getOrder() < -100);
        assertEquals(7, metrics.getMeters().size());
        assertEquals(0, count("timeout"));
        CircuitBreaker breaker = CircuitBreaker.ofDefaults("lookup");
        breaker.transitionToOpenState();
        record(CallNotPermittedException.createCallNotPermittedException(breaker));
        record(new CompletionException(new TimeoutException()));
        record(new SocketTimeoutException());
        record(io.netty.handler.timeout.ReadTimeoutException.INSTANCE);
        record(NotFoundException.create(false, "no server"));
        record(new IOException("private detail"));
        record(mock(CircuitBreakerStatusCodeException.class));
        record(new RuntimeException("private detail"));
        record(null);
        assertEquals(1, count("breaker_open"));
        assertEquals(3, count("timeout"));
        assertEquals(1, count("no_instance"));
        assertEquals(1, count("transport"));
        assertEquals(1, count("upstream_status"));
        assertEquals(2, count("other"));
        assertEquals(7, metrics.getMeters().size());
    }

    @Test
    void onlyAnActualResult503IsCountedAndUntrustedHeadersCannotSetTheReason() {
        var result = request("/api/seckill/result");
        observer.filter(result, ex -> {
            OrderResultObservation.authorizationUnavailable(ex);
            ex.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
            return ex.getResponse().setComplete();
        }).block();
        assertEquals(1, count("auth_dependency"));
        var payment = request("/api/seckill/result");
        payment.getAttributes().remove(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        for (var next : java.util.List.of(payment, request("/api/seckill/42/receipt"), request("/api/orders/44/payment"))) {
            observer.filter(next, ex -> {
                ex.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
                return ex.getResponse().setComplete();
            }).block();
        }
        observer.filter(request("/api/seckill/result"), ex -> {
            ex.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            return ex.getResponse().setComplete();
        }).block();
        observer.filter(request("/api/seckill/result"), ex -> Mono.never()).subscribe().dispose();
        assertEquals(0, count("other"));
        record(null);
        assertEquals(1, count("other"));
        assertEquals(1, count("auth_dependency"));
    }

    private void record(Throwable failure) {
        var request = request("/api/seckill/result");
        observer.filter(request, exchange -> {
            if (failure != null) {
                exchange.getAttributes().put(ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR, failure);
            }
            exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
            return exchange.getResponse().setComplete();
        }).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, request.getResponse().getStatusCode());
    }

    private double count(String reason) {
        return metrics.get("mall.gateway.result.unavailable").tag("reason", reason).counter().count();
    }

    private static MockServerWebExchange request(String path) {
        var exchange = MockServerWebExchange.from(MockServerHttpRequest.get(path)
                .header("X-Error-Reason", "auth_dependency").build());
        exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR, Route.async().id("seckill-read-route")
                .uri("http://localhost").predicate(ignored -> true).build());
        return exchange;
    }
}
