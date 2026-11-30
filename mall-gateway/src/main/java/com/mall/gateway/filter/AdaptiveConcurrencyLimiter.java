package com.mall.gateway.filter;

import java.time.Duration;
import java.util.function.LongSupplier;

final class AdaptiveConcurrencyLimiter {

    enum Outcome {
        SUCCESS, FAILURE, NEUTRAL
    }

    record Policy(int minimum, int initial, int maximum, Duration window, int minSamples, Duration target) {
        Policy {
            if (minimum < 1 || initial < minimum || maximum < initial
                    || window.isZero() || window.isNegative() || minSamples < 100
                    || target.isZero() || target.isNegative()) {
                throw new IllegalArgumentException("Invalid adaptive concurrency policy");
            }
        }
    }

    private final Policy policy;
    private final LongSupplier clock;
    private final long targetNanos;
    private final long windowNanos;
    private final long recoveryNanos;
    private long windowStart;
    private int limit;
    private int inFlight;
    private int healthyWindows;
    private int slowWindows;
    private long success;
    private long failed;
    private long overTarget;
    private long overRecovery;

    AdaptiveConcurrencyLimiter(Policy policy, LongSupplier clock) {
        this.policy = policy;
        this.clock = clock;
        this.limit = policy.initial();
        this.windowStart = clock.getAsLong();
        this.targetNanos = policy.target().toNanos();
        this.windowNanos = policy.window().toNanos();
        this.recoveryNanos = targetNanos * 7 / 10;
    }

    synchronized boolean tryAcquire() {
        rotate(clock.getAsLong());
        if (inFlight >= limit) {
            return false;
        }
        inFlight++;
        return true;
    }

    synchronized void complete(long elapsedNanos, Outcome outcome) {
        rotate(clock.getAsLong());
        inFlight--;
        switch (outcome) {
            case SUCCESS -> recordSuccess(elapsedNanos);
            case FAILURE -> failed++;
            default -> healthyWindows = 0;
        }
    }

    synchronized int limit() {
        rotate(clock.getAsLong());
        return limit;
    }

    synchronized int inFlight() {
        return inFlight;
    }

    private void recordSuccess(long elapsedNanos) {
        success++;
        if (elapsedNanos > targetNanos) {
            overTarget++;
        }
        if (elapsedNanos > recoveryNanos) {
            overRecovery++;
        }
    }

    private void rotate(long now) {
        if (now - windowStart < windowNanos) {
            return;
        }
        if (now - windowStart >= 2 * windowNanos) {
            healthyWindows = 0;
            slowWindows = 0;
        }
        adjustLimit();
        windowStart = now;
        success = 0;
        failed = 0;
        overTarget = 0;
        overRecovery = 0;
    }

    private void adjustLimit() {
        long samples = success + failed;
        if (samples < policy.minSamples()) {
            slowWindows = 0;
            healthyWindows = 0;
            return;
        }
        if (failed * 10 >= samples) {
            decrease();
        } else if (overTarget * 100 > success) {
            healthyWindows = 0;
            if (++slowWindows == 2) {
                decrease();
            }
        } else {
            slowWindows = 0;
            if (failed * 100 < samples && overRecovery * 100 <= success) {
                if (++healthyWindows == 3) {
                    limit = Math.min(policy.maximum(), limit + 1);
                    healthyWindows = 0;
                }
            } else {
                healthyWindows = 0;
            }
        }
    }

    private void decrease() {
        limit = Math.max(policy.minimum(), (int) (limit * 4L / 5));
        healthyWindows = 0;
        slowWindows = 0;
    }
}
