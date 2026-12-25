package com.mall.gateway.filter;

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.gateway.payment-observation.enabled", havingValue = "true")
final class PaymentGatewayTiming implements GlobalFilter, Ordered {
    private static final String KEY = PaymentGatewayTiming.class.getName();
    private static final String NAME = "mall.gateway.payment.stage";
    private final Clock clock;
    private final Timer verify;
    private final Timer revocation;
    private final Timer filters;
    private final Timer response;
    private final Timer write;
    private final Timer total;

    PaymentGatewayTiming(MeterRegistry registry) {
        clock = registry.config().clock();
        verify = registry.timer(NAME, "phase", "verify");
        revocation = registry.timer(NAME, "phase", "revocation_sign");
        filters = registry.timer(NAME, "phase", "quota_filters");
        response = registry.timer(NAME, "phase", "admission_headers");
        write = registry.timer(NAME, "phase", "write");
        total = registry.timer(NAME, "phase", "total");
    }

    @Override
    public int getOrder() {
        return -150;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (route == null || !"order-confirmed-pay-route".equals(route.getId())) {
            return chain.filter(exchange);
        }
        return Mono.defer(() -> {
            Span span = new Span(clock);
            exchange.getAttributes().put(KEY, span);
            exchange.getResponse().beforeCommit(() -> {
                span.headers = clock.monotonicTime();
                return Mono.empty();
            });
            return Mono.defer(() -> chain.filter(exchange)).doFinally(signal -> {
                exchange.getAttributes().remove(KEY, span);
                var status = exchange.getResponse().getStatusCode();
                if (signal == SignalType.ON_COMPLETE && status != null && status.is2xxSuccessful()) {
                    record(span, clock.monotonicTime());
                }
            });
        });
    }

    static void verified(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.verified = span.clock.monotonicTime();
        }
    }

    static void authorized(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.authorized = span.clock.monotonicTime();
        }
    }

    static void enteredAdmission(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.admission = span.clock.monotonicTime();
        }
    }

    private void record(Span span, long end) {
        if (span.verified < span.start || span.authorized < span.verified || span.admission < span.authorized
                || span.headers < span.admission || end < span.headers) {
            return;
        }
        verify.record(span.verified - span.start, TimeUnit.NANOSECONDS);
        revocation.record(span.authorized - span.verified, TimeUnit.NANOSECONDS);
        filters.record(span.admission - span.authorized, TimeUnit.NANOSECONDS);
        response.record(span.headers - span.admission, TimeUnit.NANOSECONDS);
        write.record(end - span.headers, TimeUnit.NANOSECONDS);
        total.record(end - span.start, TimeUnit.NANOSECONDS);
    }

    private static final class Span {
        private final Clock clock;
        private final long start;
        private volatile long verified = Long.MIN_VALUE;
        private volatile long authorized = Long.MIN_VALUE;
        private volatile long admission = Long.MIN_VALUE;
        private volatile long headers = Long.MIN_VALUE;

        private Span(Clock clock) {
            this.clock = clock;
            start = clock.monotonicTime();
        }
    }
}
