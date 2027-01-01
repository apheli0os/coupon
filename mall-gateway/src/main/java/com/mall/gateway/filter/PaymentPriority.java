package com.mall.gateway.filter;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpMethod;
import org.springframework.web.server.ServerWebExchange;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

final class PaymentPriority {
    static final String PAYMENT_TAG = "order-confirmed-pay";
    private static final String PAYMENT_ROUTE_ID = "order-confirmed-pay-route";
    private static final Pattern CONFIRMED_PAY_PATH = Pattern.compile("^/api/orders/[A-Za-z0-9_-]{1,64}/pay-confirmed/?$");

    private final Cache<Long, Boolean> intake;
    private final IntSupplier percentile;
    private final boolean enforce;

    PaymentPriority(String mode, LongSupplier clock) {
        this(mode, clock, () -> ThreadLocalRandom.current().nextInt(100));
    }

    PaymentPriority(String mode, LongSupplier clock, IntSupplier percentile) {
        this.enforce = switch (mode) {
            case "shadow" -> false;
            case "enforce" -> true;
            default -> throw new IllegalArgumentException("Invalid checkout priority mode");
        };
        this.percentile = percentile;
        this.intake = Caffeine.newBuilder().maximumSize(8192).ticker(clock::getAsLong)
                .expireAfterWrite(Duration.ofSeconds(1)).build();
    }

    boolean enforcing() {
        return enforce;
    }

    static boolean isIntake(String route) {
        return "seckill-buy".equals(route) || "coupon-claim".equals(route);
    }

    static boolean isPayment(String route) {
        return PAYMENT_TAG.equals(route);
    }

    static boolean isProtectedPayment(ServerWebExchange exchange) {
        if (exchange.getRequest().getMethod() != HttpMethod.POST) {
            return false;
        }
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (route == null || !PAYMENT_ROUTE_ID.equals(route.getId())) {
            return false;
        }
        String path = exchange.getRequest().getPath().pathWithinApplication().value();
        return CONFIRMED_PAY_PATH.matcher(path).matches() && authenticatedBuyer(exchange) > 0;
    }

    boolean defer(ServerWebExchange exchange, int percent) {
        if (exchange.getRequest().getMethod() != HttpMethod.POST) {
            return false;
        }
        long id = authenticatedBuyer(exchange);
        if (id <= 0) {
            return false;
        }
        if (percent >= 100) {
            intake.put(id, Boolean.TRUE);
            return false;
        }
        return Boolean.FALSE.equals(intake.get(id, ignored -> percentile.getAsInt() < percent));
    }

    private static long authenticatedBuyer(ServerWebExchange exchange) {
        String buyer = exchange.getRequest().getHeaders().getFirst("X-User-Id");
        if (buyer == null) {
            return -1;
        }
        try {
            long id = Long.parseLong(buyer);
            return id > 0 ? id : -1;
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }
}
