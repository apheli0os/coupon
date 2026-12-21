package com.mall.common.trace;

import com.mall.common.constants.CommonConstant;
import feign.Capability;
import feign.Client;
import feign.Request;
import io.opentelemetry.api.trace.SpanKind;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.List;
import java.util.TreeMap;

@Component
@ConditionalOnProperty(name = "mall.tracing.enabled", havingValue = "true")
public final class InternalFeignTracingCapability implements Capability {
    private final LocalTracing tracing;

    public InternalFeignTracingCapability(LocalTracing tracing) {
        this.tracing = tracing;
    }

    @Override
    public Client enrich(Client client) {
        return (request, options) -> {
            var attempt = start(request);
            if (attempt == null) {
                return client.execute(request, options);
            }
            try (var trace = attempt.trace()) {
                var response = client.execute(attempt.request(), options);
                trace.httpResponse(response.status(), attempt.operation(), false);
                return response;
            }
        };
    }

    private Attempt start(Request request) {
        TraceOperation trace = TraceOperation.DISABLED;
        try {
            String target = InternalFeignObservationConvention.destination(request);
            if ("other".equals(target)) {
                return null;
            }
            var source = LocalHttpTracingFilter.currentSource();
            String operation = InternalFeignObservationConvention.operation(request);
            trace = tracing.http(target + " " + operation, SpanKind.CLIENT, source.parent());
            var headers = new TreeMap<String, Collection<String>>(String.CASE_INSENSITIVE_ORDER);
            headers.putAll(request.headers());
            headers.remove("baggage");
            headers.remove("tracestate");
            headers.put(TraceParent.HEADER, List.of(TraceParent.encode(trace.context())));
            if (TraceIdSupport.isValid(source.logId())) {
                headers.putIfAbsent(CommonConstant.TRACE_ID_HEADER, List.of(source.logId()));
            }
            var outbound = Request.create(request.httpMethod(), request.url(), headers, request.body(), request.charset(), request.requestTemplate());
            return new Attempt(trace, outbound, operation);
        } catch (RuntimeException unavailable) {
            trace.close();
            return null;
        }
    }

    private record Attempt(TraceOperation trace, Request request, String operation) { }
}
