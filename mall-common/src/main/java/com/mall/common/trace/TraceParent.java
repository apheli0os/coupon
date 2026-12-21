package com.mall.common.trace;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.util.List;

final class TraceParent {
    static final String HEADER = "traceparent";
    private static final TextMapGetter<String> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(String value) {
            return List.of(HEADER);
        }

        @Override
        public String get(String value, String key) {
            return HEADER.equals(key) ? value : null;
        }
    };

    private TraceParent() { }

    static String encode(SpanContext source) {
        return "00-" + source.getTraceId() + "-" + source.getSpanId() + "-" + source.getTraceFlags().asHex();
    }

    static Context extract(String value) {
        if (value == null || value.length() != 55 || !value.startsWith("00-")) {
            return Context.root();
        }
        return W3CTraceContextPropagator.getInstance().extract(Context.root(), value, GETTER);
    }

    static SpanContext source(Headers headers) {
        var values = headers.headers(HEADER).iterator();
        if (!values.hasNext()) {
            return SpanContext.getInvalid();
        }
        byte[] bytes = values.next().value();
        if (values.hasNext() || bytes == null || bytes.length != 55) {
            return SpanContext.getInvalid();
        }
        return Span.fromContext(extract(new String(bytes, StandardCharsets.US_ASCII))).getSpanContext();
    }
}
