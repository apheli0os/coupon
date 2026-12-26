package com.mall.gateway.filter;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.http.HttpMethod;
import org.springframework.web.server.ServerWebExchange;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

final class PaymentPriority {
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

    boolean defer(ServerWebExchange exchange, int percent) {
        if (percent >= 100 || exchange.getRequest().getMethod() != HttpMethod.POST) {
            return false;
        }
        String buyer = exchange.getRequest().getHeaders().getFirst("X-User-Id");
        if (buyer == null) {
            return false;
        }
        try {
            long id = Long.parseLong(buyer);
            return id > 0 && Boolean.FALSE.equals(intake.get(id, ignored -> percentile.getAsInt() < percent));
        } catch (NumberFormatException invalid) {
            return false;
        }
    }
}
