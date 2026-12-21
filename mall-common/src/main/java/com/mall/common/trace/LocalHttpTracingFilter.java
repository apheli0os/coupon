package com.mall.common.trace;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerMapping;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 2)
@ConditionalOnProperty(name = "mall.tracing.enabled", havingValue = "true")
public final class LocalHttpTracingFilter extends OncePerRequestFilter {
    private static final String SOURCE = LocalHttpTracingFilter.class.getName() + ".source";
    private final LocalTracing tracing;
    private final byte[] key;

    public LocalHttpTracingFilter(LocalTracing tracing, InternalServiceKey internalKey) {
        this.tracing = tracing;
        this.key = internalKey.value().getBytes(StandardCharsets.UTF_8);
    }

    record Source(Context parent, String logId) { }

    static Source currentSource() {
        var request = RequestContextHolder.getRequestAttributes();
        if (request != null && request.getAttribute(SOURCE, RequestAttributes.SCOPE_REQUEST) instanceof Source source) {
            return source;
        }
        return new Source(Context.current(), MDC.get(CommonConstant.MDC_TRACE_ID));
    }

    private Context trustedParent(HttpServletRequest request) {
        var headers = request.getHeaders(TraceParent.HEADER);
        if (!headers.hasMoreElements()) {
            return Context.root();
        }
        String candidate = headers.nextElement();
        String supplied = request.getHeader(CommonConstant.INTERNAL_AUTH_HEADER);
        if (headers.hasMoreElements() || supplied == null || !MessageDigest.isEqual(key, supplied.getBytes(StandardCharsets.UTF_8))) {
            return Context.root();
        }
        return TraceParent.extract(candidate);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith("/api/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        TraceOperation server;
        try {
            server = tracing.http("HTTP server", SpanKind.SERVER, trustedParent(request));
        } catch (RuntimeException unavailable) {
            chain.doFilter(request, response);
            return;
        }
        try (server) {
            request.setAttribute(SOURCE, new Source(Context.root().with(Span.wrap(server.context())), MDC.get(CommonConstant.MDC_TRACE_ID)));
            chain.doFilter(request, response);
            var handler = request.getAttribute(HandlerMapping.BEST_MATCHING_HANDLER_ATTRIBUTE);
            server.httpResponse(response.getStatus(), handler instanceof HandlerMethod method ? method.getMethod().getName() : null, true);
        } finally {
            request.removeAttribute(SOURCE);
        }
    }
}
