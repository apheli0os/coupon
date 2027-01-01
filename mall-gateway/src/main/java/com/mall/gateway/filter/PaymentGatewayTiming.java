package com.mall.gateway.filter;

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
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
    private static final String ROUTE_ID = "order-confirmed-pay-route";
    private static final String NAME = "mall.gateway.payment.stage";
    private static final String DETAIL = "mall.gateway.payment.detail";
    private static final String ATTESTED = "mall.gateway.payment.attested";
    private final Clock clock;
    private final Timer verify;
    private final Timer revocation;
    private final Timer filters;
    private final Timer response;
    private final Timer write;
    private final Timer total;
    private final Timer redisDecision;
    private final Timer sign;
    private final Timer route;
    private final Timer upstream;
    private final Counter attested;

    PaymentGatewayTiming(MeterRegistry registry) {
        clock = registry.config().clock();
        verify = registry.timer(NAME, "phase", "verify");
        revocation = registry.timer(NAME, "phase", "revocation_sign");
        filters = registry.timer(NAME, "phase", "quota_filters");
        response = registry.timer(NAME, "phase", "admission_headers");
        write = registry.timer(NAME, "phase", "write");
        total = registry.timer(NAME, "phase", "total");
        redisDecision = registry.timer(DETAIL, "phase", "redis_decision");
        sign = registry.timer(DETAIL, "phase", "sign");
        route = registry.timer(DETAIL, "phase", "route");
        upstream = registry.timer(DETAIL, "phase", "upstream");
        attested = registry.counter(ATTESTED);
    }

    @Override
    public int getOrder() {
        return -150;
    }

    static boolean isPaymentRoute(ServerWebExchange exchange) {
        Route matched = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        return matched != null && ROUTE_ID.equals(matched.getId());
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (!isPaymentRoute(exchange)) {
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

    static void authorizationDecided(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.decision = span.clock.monotonicTime();
        }
    }

    static void authorized(ServerWebExchange exchange, boolean attested) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.attested = attested;
            span.authorized = span.clock.monotonicTime();
        }
    }

    static void enteredAdmission(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.admission = span.clock.monotonicTime();
        }
    }

    static void routed(ServerWebExchange exchange) {
        Span span = exchange.getAttribute(KEY);
        if (span != null) {
            span.routed = span.clock.monotonicTime();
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
        recordDetail(span);
    }

    private void recordDetail(Span span) {
        if (span.decision == Long.MIN_VALUE || span.routed == Long.MIN_VALUE
                || span.decision < span.verified || span.authorized < span.decision
                || span.routed < span.admission || span.headers < span.routed) {
            return;
        }
        redisDecision.record(span.decision - span.verified, TimeUnit.NANOSECONDS);
        sign.record(span.authorized - span.decision, TimeUnit.NANOSECONDS);
        route.record(span.routed - span.admission, TimeUnit.NANOSECONDS);
        upstream.record(span.headers - span.routed, TimeUnit.NANOSECONDS);
        if (span.attested) {
            attested.increment();
        }
    }

    private static final class Span {
        private final Clock clock;
        private final long start;
        private volatile long verified = Long.MIN_VALUE;
        private volatile long decision = Long.MIN_VALUE;
        private volatile long authorized = Long.MIN_VALUE;
        private volatile long admission = Long.MIN_VALUE;
        private volatile long routed = Long.MIN_VALUE;
        private volatile long headers = Long.MIN_VALUE;
        private volatile boolean attested;

        private Span(Clock clock) {
            this.clock = clock;
            start = clock.monotonicTime();
        }
    }
}
