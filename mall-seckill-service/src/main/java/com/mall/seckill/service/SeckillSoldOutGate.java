package com.mall.seckill.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

@Component
public final class SeckillSoldOutGate {

    private static final Duration MAX_TTL = Duration.ofSeconds(1);
    private record Scope(long activityId, int lane) { }

    private final ConcurrentHashMap<Scope, Long> expiresAt = new ConcurrentHashMap<>();
    private final LongSupplier clock;
    private final long ttlNanos;

    @Autowired
    public SeckillSoldOutGate(@Value("${mall.seckill.sold-out-cache-ttl:1s}") Duration ttl) {
        this(ttl, System::nanoTime);
    }

    SeckillSoldOutGate(Duration ttl, LongSupplier clock) {
        if (ttl.isNegative() || ttl.compareTo(MAX_TTL) > 0) {
            throw new IllegalArgumentException("Sold-out cache TTL must be between 0 and 1 second");
        }
        this.clock = clock;
        this.ttlNanos = ttl.toNanos();
    }

    public boolean isSoldOut(long activityId) {
        return isSoldOut(activityId, 0);
    }

    public boolean isSoldOut(long activityId, int lane) {
        var scope = new Scope(activityId, lane);
        Long deadline = expiresAt.get(scope);
        if (deadline == null) {
            return false;
        }
        if (clock.getAsLong() - deadline < 0) {
            return true;
        }
        expiresAt.remove(scope, deadline);
        return false;
    }

    public void markSoldOut(long activityId) {
        markSoldOut(activityId, 0);
    }

    public void markSoldOut(long activityId, int lane) {
        if (ttlNanos > 0) {
            expiresAt.put(new Scope(activityId, lane), clock.getAsLong() + ttlNanos);
        }
    }

    public void clear(long activityId) {
        for (int lane = 0; lane < 8; lane++) {
            clear(activityId, lane);
        }
    }

    public void clear(long activityId, int lane) {
        expiresAt.remove(new Scope(activityId, lane));
    }

    @Scheduled(fixedDelay = 60000)
    void evictExpired() {
        long now = clock.getAsLong();
        expiresAt.forEach((scope, deadline) -> {
            if (now - deadline >= 0) {
                expiresAt.remove(scope, deadline);
            }
        });
    }
}
