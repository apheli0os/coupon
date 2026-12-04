package com.mall.gateway.filter;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
    private final AtomicLong windowStart;
    private final AtomicLong admissionState;
    private final AtomicBoolean rotating = new AtomicBoolean();
    private final AtomicLong fastSuccesses = new AtomicLong();
    private final AtomicLong moderateSuccesses = new AtomicLong();
    private final AtomicLong slowSuccesses = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile int healthyWindows;
    private volatile int slowWindows;

    AdaptiveConcurrencyLimiter(Policy policy, LongSupplier clock) {
        this.policy = policy;
        this.clock = clock;
        this.admissionState = new AtomicLong(packAdmissionState(policy.initial(), 0));
        this.windowStart = new AtomicLong(clock.getAsLong());
        this.targetNanos = policy.target().toNanos();
        this.windowNanos = policy.window().toNanos();
        this.recoveryNanos = targetNanos / 10 * 7 + targetNanos % 10 * 7 / 10;
    }

    boolean tryAcquire() {
        rotate(clock.getAsLong());
        long current;
        int inFlight;
        int limit;
        do {
            current = admissionState.get();
            inFlight = inFlight(current);
            limit = currentLimit(current);
            if (inFlight >= limit) {
                return false;
            }
        } while (!admissionState.compareAndSet(current, packAdmissionState(limit, inFlight + 1)));
        return true;
    }

    void complete(long elapsedNanos, Outcome outcome) {
        if (!release() || outcome == Outcome.NEUTRAL) {
            return;
        }
        rotate(clock.getAsLong());
        if (outcome == Outcome.FAILURE) {
            failures.incrementAndGet();
        } else {
            recordSuccess(elapsedNanos);
        }
    }

    int limit() {
        rotate(clock.getAsLong());
        return currentLimit(admissionState.get());
    }

    int inFlight() {
        return inFlight(admissionState.get());
    }

    private boolean release() {
        long current;
        int inFlight;
        do {
            current = admissionState.get();
            inFlight = inFlight(current);
            if (inFlight == 0) {
                return false;
            }
        } while (!admissionState.compareAndSet(current, packAdmissionState(currentLimit(current), inFlight - 1)));
        return true;
    }

    private static long packAdmissionState(int limit, int inFlight) {
        return ((long) limit << Integer.SIZE) | inFlight;
    }

    private static int currentLimit(long state) {
        return (int) (state >>> Integer.SIZE);
    }

    private static int inFlight(long state) {
        return (int) state;
    }

    private void recordSuccess(long elapsedNanos) {
        if (elapsedNanos > targetNanos) {
            slowSuccesses.incrementAndGet();
        } else if (elapsedNanos > recoveryNanos) {
            moderateSuccesses.incrementAndGet();
        } else {
            fastSuccesses.incrementAndGet();
        }
    }

    private void rotate(long now) {
        if (now - windowStart.get() < windowNanos || !rotating.compareAndSet(false, true)) {
            return;
        }
        try {
            long elapsed = now - windowStart.get();
            if (elapsed < windowNanos) {
                return;
            }
            adjustLimit(elapsed - windowNanos < windowNanos);
            windowStart.set(now);
        } finally {
            rotating.set(false);
        }
    }

    private void adjustLimit(boolean consecutive) {
        long overTarget = slowSuccesses.getAndSet(0);
        long overRecovery = overTarget + moderateSuccesses.getAndSet(0);
        long success = overRecovery + fastSuccesses.getAndSet(0);
        long failed = failures.getAndSet(0);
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
            slowWindows = consecutive ? slowWindows + 1 : 0;
            if (slowWindows == 2) {
                decrease();
            }
        } else {
            slowWindows = 0;
            if (failed * 100 < samples && overRecovery * 100 <= success) {
                healthyWindows = consecutive ? healthyWindows + 1 : 0;
                boolean clean = overTarget == 0 && failed == 0;
                if (clean || healthyWindows == 2) {
                    recover();
                }
            } else {
                healthyWindows = 0;
            }
        }
    }

    private void decrease() {
        int limit = currentLimit(admissionState.get());
        setLimit(Math.max(policy.minimum(), (int) (limit * 4L / 5)));
        healthyWindows = 0;
        slowWindows = 0;
    }

    private void recover() {
        int limit = currentLimit(admissionState.get());
        long step = (limit + 9L) / 10;
        setLimit((int) Math.min(policy.maximum(), limit + step));
        healthyWindows = 0;
    }

    private void setLimit(int limit) {
        admissionState.getAndUpdate(current -> packAdmissionState(limit, inFlight(current)));
    }
}
