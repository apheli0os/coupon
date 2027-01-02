package com.mall.order.config;

import com.mall.order.config.CheckoutPhaseTracker.Kind;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.regex.Pattern;

@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public final class CheckoutPhaseFilter extends OncePerRequestFilter implements Ordered {

    private static final Pattern PAY_CONFIRMED_PATH = Pattern.compile("^/api/orders/[^/]+/pay-confirmed/?$");
    private static final Pattern APPLY_COUPON_PATH = Pattern.compile("^/api/orders/[^/]+/apply-coupon/?$");

    private final CheckoutPhaseTracker tracker;

    public CheckoutPhaseFilter(CheckoutPhaseTracker tracker) {
        this.tracker = tracker;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 1;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        Kind kind = matchKind(request);
        if (kind == null) {
            filterChain.doFilter(request, response);
            return;
        }
        var previous = tracker.begin(kind);
        boolean completed = false;
        try {
            filterChain.doFilter(request, response);
            completed = true;
        } finally {
            tracker.end(previous, completed, response.getStatus());
        }
    }

    static Kind matchKind(HttpServletRequest request) {
        if (request == null || !"POST".equals(request.getMethod())) {
            return null;
        }
        String path = applicationPath(request);
        if (path == null) {
            return null;
        }
        if (PAY_CONFIRMED_PATH.matcher(path).matches()) {
            return Kind.PAY;
        }
        if (APPLY_COUPON_PATH.matcher(path).matches()) {
            return Kind.BIND;
        }
        return null;
    }

    private static String applicationPath(HttpServletRequest request) {
        String uri = request.getRequestURI();
        if (uri == null) {
            return null;
        }
        String contextPath = request.getContextPath();
        if (contextPath != null && !contextPath.isEmpty() && uri.startsWith(contextPath)) {
            return uri.substring(contextPath.length());
        }
        return uri;
    }
}
