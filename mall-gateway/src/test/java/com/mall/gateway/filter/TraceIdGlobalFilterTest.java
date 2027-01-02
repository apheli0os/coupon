package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class TraceIdGlobalFilterTest {

    private final TraceIdGlobalFilter filter = new TraceIdGlobalFilter();

    @Test
    void filter_shouldReplaceForgedTraceIdAndSetResponseHeader() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/coupon/templates")
                .header(TraceIdGlobalFilter.TRACE_ID_HEADER, "forged-trace-id")
                .header("TraceParent", "forged")
                .header("tracestate", "private")
                .header("Baggage", "private")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        filter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        assertNotNull(forwarded.get());
        for (String header : List.of("traceparent", "tracestate", "baggage")) {
            assertFalse(forwarded.get().getRequest().getHeaders().containsKey(header));
        }
        String reqTraceId = forwarded.get().getRequest().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
        String respTraceId = exchange.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
        assertNotNull(reqTraceId);
        assertFalse(reqTraceId.isBlank());
        assertNotEquals("forged-trace-id", reqTraceId);
        assertEquals(reqTraceId, respTraceId);
        assertEquals(-200, filter.getOrder());
    }

    @Test
    void cleanRequestsCanShareTheAuthenticationRewriteWithoutSharingTraceIds() {
        for (boolean combine : List.of(false, true)) {
            var registry = new SimpleMeterRegistry();
            try {
                var trace = new TraceIdGlobalFilter(combine, registry);
                String previous = null;
                for (int i = 0; i < 2; i++) {
                    var request = MockServerHttpRequest.get("/api/orders/1").build();
                    var exchange = MockServerWebExchange.from(request);
                    trace.filter(exchange, next -> {
                        var id = exchange.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
                        assertNotNull(id);
                        if (combine) {
                            assertSame(request, next.getRequest());
                            assertNull(request.getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER));
                        } else {
                            assertNotSame(request, next.getRequest());
                            assertEquals(id, next.getRequest().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER));
                        }
                        return Mono.empty();
                    }).block();
                    String current = exchange.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
                    assertNotEquals(previous, current);
                    previous = current;
                }
                assertEquals(combine ? 1.0 : 0.0, registry.get("mall.gateway.trace.combined.enabled").gauge().value());
                assertEquals(combine ? 2.0 : 0.0, registry.get("mall.gateway.trace.combined.deferred").counter().count());
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void incomingMetadataAlwaysTakesTheImmediateSanitizationPath() {
        var registry = new SimpleMeterRegistry();
        try {
            var trace = new TraceIdGlobalFilter(true, registry);
            for (String name : List.of("x-TRACE-id", "TraceParent", "tracestate", "Baggage")) {
                for (String value : List.of("", "forged")) {
                    var request = MockServerHttpRequest.get("/api/orders/1").header(name, value).build();
                    var exchange = MockServerWebExchange.from(request);
                    trace.filter(exchange, next -> {
                        assertNotSame(request, next.getRequest());
                        var headers = next.getRequest().getHeaders();
                        for (String stripped : List.of("traceparent", "tracestate", "baggage")) {
                            assertFalse(headers.containsKey(stripped));
                        }
                        String id = headers.getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER);
                        assertNotNull(id);
                        assertNotEquals(value, id);
                        assertEquals(exchange.getResponse().getHeaders().getFirst(TraceIdGlobalFilter.TRACE_ID_HEADER), id);
                        return Mono.empty();
                    }).block();
                }
            }
            assertEquals(0.0, registry.get("mall.gateway.trace.combined.deferred").counter().count());
        } finally {
            registry.close();
        }
    }
}
