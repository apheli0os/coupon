package com.mall.common.trace;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;

public final class TraceOperation implements AutoCloseable {
    private static final ContextKey<String> SEND_HEADER = ContextKey.named("mall.durable.send");
    public static final TraceOperation DISABLED = new TraceOperation(Span.getInvalid(), null);
    private final Span span;
    private final Scope scope;
    private boolean completed;

    private TraceOperation(Span span, Scope scope) {
        this.span = span;
        this.scope = scope;
    }

    static TraceOperation open(SpanBuilder builder) {
        return open(builder, false);
    }

    static TraceOperation open(SpanBuilder builder, boolean producer) {
        Span span = builder.startSpan();
        try {
            var current = Context.root().with(span);
            if (producer && span.getSpanContext().isSampled()) {
                current = current.with(SEND_HEADER, TraceParent.encode(span.getSpanContext()));
            }
            return new TraceOperation(span, current.makeCurrent());
        } catch (RuntimeException unavailable) {
            span.end();
            return DISABLED;
        }
    }

    SpanContext context() {
        return span.getSpanContext();
    }

    static String currentSendHeader() {
        return Context.current().get(SEND_HEADER);
    }

    void httpResponse(int status, String operation, boolean server) {
        if (scope == null) {
            return;
        }
        try {
            if (operation != null) {
                span.setAttribute("mall.operation", operation);
            }
            span.setAttribute("http.response.status_code", status);
            completed = status > 0 && status < (server ? 500 : 400);
        } catch (RuntimeException ignored) {
        }
    }

    public void completed() {
        if (scope != null) {
            completed = true;
        }
    }

    @Override
    public void close() {
        if (scope == null) {
            return;
        }
        try {
            scope.close();
        } catch (RuntimeException ignored) {
        }
        try {
            if (!completed) {
                span.setStatus(StatusCode.ERROR);
            }
            span.end();
        } catch (RuntimeException ignored) {
        }
    }
}
