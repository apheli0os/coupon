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

    enum Decision {
        ALLOW, ALLOW_AFTER_RECOVERY, DEFER_BASELINE, DEFER_EARLY;

        boolean deferred() {
            return this == DEFER_BASELINE || this == DEFER_EARLY;
        }
    }

    private final Cache<Long, Decision> intake;
    private final IntSupplier percentile;
    private final boolean enforce;
    private final boolean earlyIntake;

    PaymentPriority(String mode, LongSupplier clock) {
        this(mode, false, clock);
    }

    PaymentPriority(String mode, boolean earlyIntake, LongSupplier clock) {
        this(mode, earlyIntake, clock, () -> ThreadLocalRandom.current().nextInt(100));
    }

    PaymentPriority(String mode, LongSupplier clock, IntSupplier percentile) {
        this(mode, false, clock, percentile);
    }

    PaymentPriority(String mode, boolean earlyIntake, LongSupplier clock, IntSupplier percentile) {
        this.enforce = switch (mode) {
            case "shadow" -> false;
            case "enforce" -> true;
            default -> throw new IllegalArgumentException("Invalid checkout priority mode");
        };
        this.earlyIntake = this.enforce && earlyIntake;
        this.percentile = percentile;
        this.intake = Caffeine.newBuilder().maximumSize(8192).ticker(clock::getAsLong)
                .expireAfterWrite(Duration.ofSeconds(1)).build();
    }

    boolean enforcing() {
        return enforce;
    }

    boolean earlyIntakeEnabled() {
        return earlyIntake;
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
        return evaluate(exchange, percent, percent).deferred();
    }

    Decision evaluate(ServerWebExchange exchange, int effectivePercent, int baselinePercent) {
        if (exchange.getRequest().getMethod() != HttpMethod.POST) {
            return Decision.ALLOW;
        }
        long id = authenticatedBuyer(exchange);
        if (id <= 0) {
            return Decision.ALLOW;
        }
        int baseline = Math.max(0, Math.min(100, baselinePercent));
        int effective = Math.max(0, Math.min(baseline, effectivePercent));
        if (effective >= 100) {
            Decision previous = intake.asMap().put(id, Decision.ALLOW);
            return previous != null && previous.deferred() ? Decision.ALLOW_AFTER_RECOVERY : Decision.ALLOW;
        }
        return intake.get(id, ignored -> {
            int draw = percentile.getAsInt();
            if (draw < effective) {
                return Decision.ALLOW;
            }
            return draw < baseline ? Decision.DEFER_EARLY : Decision.DEFER_BASELINE;
        });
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
