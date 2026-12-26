package com.mall.gateway.filter;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.factory.SpringCloudCircuitBreakerFilterFactory.CircuitBreakerStatusCodeException;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.EnumMap;
import java.util.Locale;
import java.util.concurrent.TimeoutException;

@Component
final class OrderResultObservation implements GlobalFilter, Ordered {
    private static final String AUTH_FAILURE = OrderResultObservation.class.getName() + ".auth";
    private final EnumMap<Cause, Counter> counts = new EnumMap<>(Cause.class);

    enum Cause {
        AUTH_DEPENDENCY, BREAKER_OPEN, TIMEOUT, NO_INSTANCE, TRANSPORT, UPSTREAM_STATUS, OTHER
    }

    OrderResultObservation(MeterRegistry registry) {
        for (Cause reason : Cause.values()) {
            counts.put(reason, registry.counter("mall.gateway.result.unavailable",
                    "reason", reason.name().toLowerCase(Locale.ROOT)));
        }
    }

    static void authorizationUnavailable(ServerWebExchange exchange) {
        exchange.getAttributes().put(AUTH_FAILURE, Boolean.TRUE);
    }

    @Override
    public int getOrder() {
        return -151;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (route != null && "seckill-read-route".equals(route.getId()) && HttpMethod.GET.equals(exchange.getRequest().getMethod())
                && "/api/seckill/result".equals(exchange.getRequest().getPath().pathWithinApplication().value())) {
            exchange.getResponse().beforeCommit(() -> {
                if (HttpStatus.SERVICE_UNAVAILABLE.equals(exchange.getResponse().getStatusCode())) {
                    record(exchange);
                }
                return Mono.empty();
            });
        }
        return chain.filter(exchange);
    }

    private void record(ServerWebExchange exchange) {
        try {
            Cause reason = Boolean.TRUE.equals(exchange.getAttribute(AUTH_FAILURE)) ? Cause.AUTH_DEPENDENCY
                    : classify(exchange.getAttribute(ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR));
            counts.get(reason).increment();
        } catch (RuntimeException ignored) {
        }
    }

    private static Cause classify(Object failure) {
        for (int depth = 0; depth < 8 && failure instanceof Throwable error; depth++, failure = error.getCause()) {
            if (error instanceof CallNotPermittedException) {
                return Cause.BREAKER_OPEN;
            }
            if (error instanceof TimeoutException || error instanceof SocketTimeoutException
                    || error instanceof io.netty.handler.timeout.TimeoutException) {
                return Cause.TIMEOUT;
            }
            if (error instanceof NotFoundException) {
                return Cause.NO_INSTANCE;
            }
            if (error instanceof CircuitBreakerStatusCodeException) {
                return Cause.UPSTREAM_STATUS;
            }
            if (error instanceof IOException) {
                return Cause.TRANSPORT;
            }
        }
        return Cause.OTHER;
    }
}
