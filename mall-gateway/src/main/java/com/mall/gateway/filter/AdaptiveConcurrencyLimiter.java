package com.mall.gateway.filter;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

final class AdaptiveConcurrencyLimiter {

    private static final long RETIRED = Long.MIN_VALUE;

    enum Outcome {
        SUCCESS, FAILURE, NEUTRAL
    }

    enum Acquisition {
        ACQUIRED, SATURATED, RETIRED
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
    private final AtomicLong admissionState;
    private final AtomicBoolean rotating = new AtomicBoolean();
    private final AtomicReference<Window> window;
    private volatile int healthyWindows;
    private volatile int slowWindows;

    AdaptiveConcurrencyLimiter(Policy policy, LongSupplier clock) {
        this.policy = policy;
        this.clock = clock;
        this.admissionState = new AtomicLong(packAdmissionState(policy.initial(), 0));
        this.window = new AtomicReference<>(Window.empty(clock.getAsLong()));
        this.targetNanos = policy.target().toNanos();
        this.windowNanos = policy.window().toNanos();
        this.recoveryNanos = targetNanos / 10 * 7 + targetNanos % 10 * 7 / 10;
    }

    boolean tryAcquire() {
        return acquire() == Acquisition.ACQUIRED;
    }

    Acquisition acquire() {
        rotate(clock.getAsLong());
        long current;
        int inFlight;
        int limit;
        do {
            current = admissionState.get();
            if (current < 0) {
                return Acquisition.RETIRED;
            }
            inFlight = inFlight(current);
            limit = currentLimit(current);
            if (inFlight >= limit) {
                return Acquisition.SATURATED;
            }
        } while (!admissionState.compareAndSet(current, packAdmissionState(limit, inFlight + 1)));
        return Acquisition.ACQUIRED;
    }

    boolean retireIfIdle() {
        long current = admissionState.get();
        while (current >= 0 && inFlight(current) == 0) {
            if (admissionState.compareAndSet(current, current | RETIRED)) {
                return true;
            }
            current = admissionState.get();
        }
        return false;
    }

    void reactivate() {
        admissionState.getAndUpdate(current -> current & Long.MAX_VALUE);
    }

    void complete(long elapsedNanos, Outcome outcome) {
        if (!release() || outcome == Outcome.NEUTRAL) {
            return;
        }
        rotate(clock.getAsLong());
        window.updateAndGet(current -> current.record(outcome, elapsedNanos, recoveryNanos, targetNanos));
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
        return (int) ((state & Long.MAX_VALUE) >>> Integer.SIZE);
    }

    private static int inFlight(long state) {
        return (int) state;
    }

    private void rotate(long now) {
        if (now - window.get().start() < windowNanos || !rotating.compareAndSet(false, true)) {
            return;
        }
        try {
            long elapsed = now - window.get().start();
            if (elapsed < windowNanos) {
                return;
            }
            adjustLimit(window.getAndSet(Window.empty(now)), elapsed - windowNanos < windowNanos);
        } finally {
            rotating.set(false);
        }
    }

    private void adjustLimit(Window sample, boolean consecutive) {
        long overTarget = sample.slow();
        long overRecovery = overTarget + sample.moderate();
        long success = overRecovery + sample.fast();
        long failed = sample.failed();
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
        admissionState.getAndUpdate(current -> (current & RETIRED) | packAdmissionState(limit, inFlight(current)));
    }

    private record Window(long start, long fast, long moderate, long slow, long failed) {
        private static Window empty(long start) {
            return new Window(start, 0, 0, 0, 0);
        }

        private Window record(Outcome outcome, long elapsed, long recovery, long target) {
            if (outcome == Outcome.FAILURE) {
                return new Window(start, fast, moderate, slow, failed + 1);
            }
            if (elapsed > target) {
                return new Window(start, fast, moderate, slow + 1, failed);
            }
            if (elapsed > recovery) {
                return new Window(start, fast, moderate + 1, slow, failed);
            }
            return new Window(start, fast + 1, moderate, slow, failed);
        }
    }
}
