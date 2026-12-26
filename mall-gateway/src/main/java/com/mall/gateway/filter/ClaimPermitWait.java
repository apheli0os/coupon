package com.mall.gateway.filter;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

final class ClaimPermitWait {
    private static final Duration RECHECK = Duration.ofMillis(4);
    private final AtomicInteger waiting = new AtomicInteger();
    private final AtomicLong entered;
    private final AtomicLong admitted;
    private final AtomicLong expired;
    private final AtomicLong cancelled;
    private final AtomicLong skipped;
    private final AtomicLong unhealthy;
    private final AtomicLong overflow;
    private final int millis;
    private final LongSupplier clock;
    private final Function<Duration, Mono<Long>> delay;

    ClaimPermitWait(int millis, MeterRegistry registry) {
        this(millis, registry, Mono::delay);
    }

    ClaimPermitWait(int millis, MeterRegistry registry, Function<Duration, Mono<Long>> delay) {
        if (millis < 0 || millis > 60) {
            throw new IllegalArgumentException("Claim permit wait must be 0..60 ms");
        }
        this.millis = millis;
        this.delay = delay;
        this.clock = registry.config().clock()::monotonicTime;
        registry.gauge("mall.gateway.claim.wait.budget.ms", this, gate -> gate.millis);
        registry.gauge("mall.gateway.claim.wait.pending", waiting);
        entered = counter(registry, "entered");
        admitted = counter(registry, "admitted");
        expired = counter(registry, "expired");
        cancelled = counter(registry, "cancelled");
        skipped = counter(registry, "skipped");
        unhealthy = counter(registry, "unhealthy");
        overflow = counter(registry, "overflow");
    }

    private static AtomicLong counter(MeterRegistry registry, String result) {
        var value = new AtomicLong();
        FunctionCounter.builder("mall.gateway.claim.wait.events", value, AtomicLong::doubleValue)
                .tag("outcome", result).register(registry);
        return value;
    }

    boolean enabled() {
        return millis > 0;
    }

    int pending() {
        return waiting.get();
    }

    Mono<Void> defer(AdaptiveConcurrencyLimiter limiter, BooleanSupplier allowed,
                     Supplier<Mono<Void>> forward, Supplier<Mono<Void>> reject,
                     Function<SignalType, AdaptiveConcurrencyLimiter.Outcome> outcome) {
        return Mono.defer(() -> {
            if (!enabled() || !limiter.canAwaitClaim(true) || !allowed.getAsBoolean()) {
                skipped.incrementAndGet();
                return reject.get();
            }
            int bound = Math.min(64, Math.max(1, limiter.maximum() / 2));
            int current;
            do {
                current = waiting.get();
                if (current >= bound) {
                    overflow.incrementAndGet();
                    return reject.get();
                }
            } while (!waiting.compareAndSet(current, current + 1));
            entered.incrementAndGet();
            var slot = new Slot(outcome);
            return Mono.defer(() -> slot.check(limiter, allowed, forward, reject, 0))
                    .doFinally(signal -> slot.close(cancelled));
        });
    }

    private final class Slot {
        private final long start = clock.getAsLong();
        private final AtomicBoolean open = new AtomicBoolean(true);

        private final Function<SignalType, AdaptiveConcurrencyLimiter.Outcome> outcome;

        private Slot(Function<SignalType, AdaptiveConcurrencyLimiter.Outcome> outcome) {
            this.outcome = outcome;
        }

        private void close(AtomicLong result) {
            if (open.compareAndSet(true, false)) {
                waiting.decrementAndGet();
                result.incrementAndGet();
            }
        }

        private Mono<Void> check(AdaptiveConcurrencyLimiter limiter, BooleanSupplier allowed,
                                 Supplier<Mono<Void>> forward, Supplier<Mono<Void>> reject, int checks) {
            long remaining = millis * 1_000_000L - (clock.getAsLong() - start);
            if (remaining <= 0 || checks >= 16) {
                close(expired);
                return reject.get();
            }
            if (!limiter.canAwaitClaim(false) || !allowed.getAsBoolean()) {
                close(unhealthy);
                return reject.get();
            }
            if (!open.get()) {
                return Mono.empty();
            }
            if (limiter.tryAcquire()) {
                if (!open.compareAndSet(true, false)) {
                    limiter.complete(0, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
                    return Mono.empty();
                }
                waiting.decrementAndGet();
                admitted.incrementAndGet();
                long resumed = clock.getAsLong();
                return Mono.defer(forward).doFinally(signal -> limiter.complete(clock.getAsLong() - resumed, outcome.apply(signal)));
            }
            Duration pause = Duration.ofNanos(Math.min(RECHECK.toNanos(), remaining));
            return delay.apply(pause).then(Mono.defer(() -> check(limiter, allowed, forward, reject, checks + 1)));
        }
    }
}
