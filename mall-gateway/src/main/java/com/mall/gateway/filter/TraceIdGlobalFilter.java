package com.mall.gateway.filter;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
public final class TraceIdGlobalFilter implements GlobalFilter, Ordered {

    public static final String TRACE_ID_HEADER = "X-Trace-Id";
    private static final String DEFERRED_TRACE_ID = TraceIdGlobalFilter.class.getName() + ".deferredTraceId";

    private final boolean combineHeaders;
    private final Counter deferred;

    public TraceIdGlobalFilter() {
        this(false, null);
    }

    @Autowired
    public TraceIdGlobalFilter(
            @Value("${mall.gateway.combine-trace-headers:false}") boolean combineHeaders,
            @Nullable MeterRegistry registry) {
        this.combineHeaders = combineHeaders;
        if (registry != null) {
            Gauge.builder("mall.gateway.trace.combined.enabled", this, filter -> filter.combineHeaders ? 1 : 0)
                    .register(registry);
            this.deferred = Counter.builder("mall.gateway.trace.combined.deferred").register(registry);
        } else {
            this.deferred = null;
        }
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        exchange.getResponse().getHeaders().set(TRACE_ID_HEADER, traceId);
        if (combineHeaders && !hasTraceHeaders(exchange.getRequest().getHeaders())) {
            exchange.getAttributes().put(DEFERRED_TRACE_ID, traceId);
            if (deferred != null) {
                deferred.increment();
            }
            return chain.filter(exchange);
        }
        exchange.getAttributes().remove(DEFERRED_TRACE_ID);
        ServerWebExchange mutated = exchange.mutate()
                .request(builder -> builder.headers(headers -> applyTraceHeaders(headers, traceId)))
                .build();
        return chain.filter(mutated);
    }

    static void applyDeferredTraceHeaders(HttpHeaders headers, ServerWebExchange exchange) {
        String traceId = exchange.getAttribute(DEFERRED_TRACE_ID);
        if (traceId != null) {
            applyTraceHeaders(headers, traceId);
        }
    }

    private static boolean hasTraceHeaders(HttpHeaders headers) {
        return headers.containsKey(TRACE_ID_HEADER)
                || headers.containsKey("traceparent")
                || headers.containsKey("tracestate")
                || headers.containsKey("baggage");
    }

    private static void applyTraceHeaders(HttpHeaders headers, String traceId) {
        headers.remove("traceparent");
        headers.remove("tracestate");
        headers.remove("baggage");
        headers.set(TRACE_ID_HEADER, traceId);
    }

    @Override
    public int getOrder() {
        return -200;
    }
}
