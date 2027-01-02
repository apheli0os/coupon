package com.mall.gateway.filter;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

final class AdaptiveConcurrencyLimiter {

    private static final long RETIRED = Long.MIN_VALUE;
    private static final int SATURATED_MIN_SAMPLES = 20;
    private static final long NO_PRESSURE = -1;
    private static final long SHARED = -2;
    private static final double MIN_GAIN = 1.03;

    enum Outcome {
        SUCCESS, FAILURE, NEUTRAL
    }

    enum Acquisition {
        ACQUIRED, RESERVED, OBSERVED, SATURATED, RETIRED
    }

    enum ReserveDenial {
        URGENT_CUT("urgent_cut"),
        RECENT_CUT("recent_cut"),
        FAILURES("failures"),
        SEVERE_LATENCY("severe_latency"),
        HARD_CAP("hard_cap"),
        RESERVE_EXHAUSTED("reserve_exhausted");

        final String tag;

        ReserveDenial(String tag) {
            this.tag = tag;
        }
    }

    record Saturation(int inFlight, int limit, int maximum, double windowMillis, long successes, long failures,
                      long moderate, long slow, double meanMillis, int completedPeak) { }

    record Intake(int limit, int inFlight, int baseline, int percent, boolean recoveryPressure) {
        static final Intake OPEN = new Intake(1, 0, 100, 100, false);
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

    @FunctionalInterface
    interface RejectionObserver {
        void rejected(int held, int localLimit, int routeAllowance);
    }

    private final RejectionObserver rejectionObserver;
    private final Policy policy;
    private final LongSupplier clock;
    private final long targetNanos;
    private final long windowNanos;
    private final long recoveryNanos;
    private final AtomicLong admissionState;
    private final AtomicBoolean rotating = new AtomicBoolean();
    private final AtomicReference<Window> window;
    private int healthyWindows;
    private int lowTrafficRecoveryWindows;
    private int slowWindows;
    private int growthCooldown;
    private double rateBeforeGrowth;
    private double latencyBeforeCut;
    private volatile double baselineNanos = Double.NaN;
    private volatile double successfulRate = Double.NaN;
    private volatile long lastCut;
    private volatile boolean hasCut;
    private volatile boolean urgentCut;
    private long errorCuts;
    private long severeCuts;
    private long tailCuts;
    private volatile boolean slowPressure;
    private volatile int cutReference;
    private volatile Saturation lastSaturation;

    AdaptiveConcurrencyLimiter(Policy policy, LongSupplier clock) {
        this(policy, clock, null);
    }

    AdaptiveConcurrencyLimiter(Policy policy, LongSupplier clock, RejectionObserver rejectionObserver) {
        this.rejectionObserver = rejectionObserver;
        this.policy = policy;
        this.clock = clock;
        this.cutReference = policy.initial();
        this.admissionState = new AtomicLong(packAdmissionState(policy.initial(), 0));
        this.targetNanos = policy.target().toNanos();
        this.windowNanos = policy.window().toNanos();
        this.recoveryNanos = targetNanos / 10 * 7 + targetNanos % 10 * 7 / 10;
        this.window = new AtomicReference<>(Window.empty(clock.getAsLong(), targetNanos));
    }

    boolean tryAcquire() {
        return acquire() == Acquisition.ACQUIRED;
    }

    Acquisition acquire() {
        return acquire(Integer.MAX_VALUE);
    }

    Acquisition acquire(int ceiling) {
        return acquire(ceiling, ceiling, false);
    }

    Acquisition acquire(int ceiling, int hardCeiling, boolean shadow) {
        return acquire(ceiling, hardCeiling, shadow, false);
    }

    Acquisition acquire(int ceiling, int hardCeiling, boolean shadow, boolean observeSaturation) {
        return acquire(ceiling, hardCeiling, shadow, observeSaturation, false, null);
    }

    Acquisition acquirePayment(boolean allowReserve, boolean shadow) {
        return acquirePayment(allowReserve, shadow, null);
    }

    Acquisition acquirePayment(boolean allowReserve, boolean shadow, Consumer<ReserveDenial> reserveDenied) {
        return acquire(Integer.MAX_VALUE, Integer.MAX_VALUE, shadow, false, allowReserve, reserveDenied);
    }

    private Acquisition acquire(int ceiling, int hardCeiling, boolean shadow, boolean observeSaturation,
                                boolean allowReserve, Consumer<ReserveDenial> reserveDenied) {
        rotate(clock.getAsLong());
        long current;
        int inFlight;
        int limit;
        int effectiveLimit;
        ReserveDenial denial;
        do {
            current = admissionState.get();
            if (current < 0) {
                return Acquisition.RETIRED;
            }
            inFlight = inFlight(current);
            limit = currentLimit(current);
            denial = allowReserve ? paymentReserveDenial(limit) : null;
            effectiveLimit = allowReserve && denial == null ? expandedPaymentLimit(limit) : limit;
            if (inFlight >= policy.maximum() || inFlight >= hardCeiling
                    || !shadow && (inFlight >= effectiveLimit || inFlight >= ceiling)) {
                if (allowReserve && !shadow && reserveDenied != null) {
                    ReserveDenial cause = denial != null ? denial : ReserveDenial.RESERVE_EXHAUSTED;
                    try {
                        reserveDenied.accept(cause);
                    } catch (RuntimeException ignored) {
                    }
                }
                if (rejectionObserver != null) {
                    try {
                        rejectionObserver.rejected(inFlight, shadow ? policy.maximum() : effectiveLimit,
                                shadow ? hardCeiling : Math.min(ceiling, hardCeiling));
                    } catch (RuntimeException ignored) {
                    }
                }
                if (observeSaturation) {
                    Window seen = window.get();
                    double average = seen.success() == 0 ? 0 : seen.duration() / seen.success() / 1_000_000.0;
                    double age = Math.max(0, clock.getAsLong() - seen.start()) / 1_000_000.0;
                    lastSaturation = new Saturation(inFlight, limit, policy.maximum(), age, seen.success(),
                            seen.failed(), seen.moderate(), seen.slow(), average, seen.peak());
                }
                return Acquisition.SATURATED;
            }
        } while (!admissionState.compareAndSet(current, packAdmissionState(limit, inFlight + 1)));
        if (inFlight >= effectiveLimit || inFlight >= ceiling) {
            return Acquisition.OBSERVED;
        }
        return inFlight >= limit ? Acquisition.RESERVED : Acquisition.ACQUIRED;
    }

    int protectedPaymentLimit() {
        return protectedPaymentLimit(limit());
    }

    private int protectedPaymentLimit(int limit) {
        return paymentReserveDenial(limit) == null ? expandedPaymentLimit(limit) : limit;
    }

    private int expandedPaymentLimit(int limit) {
        int reserve = Math.max(1, limit / 4);
        return (int) Math.min(policy.maximum(), (long) limit + reserve);
    }

    private ReserveDenial paymentReserveDenial(int limit) {
        if (limit >= policy.maximum()) {
            return ReserveDenial.HARD_CAP;
        }
        if (urgentCut) {
            return ReserveDenial.URGENT_CUT;
        }
        if (hasCut && clock.getAsLong() - lastCut < windowNanos) {
            return ReserveDenial.RECENT_CUT;
        }
        Window seen = window.get();
        if (seen.failed() > 0) {
            return ReserveDenial.FAILURES;
        }
        if (seen.severe() > 0) {
            return ReserveDenial.SEVERE_LATENCY;
        }
        return null;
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
        complete(elapsedNanos, outcome, SHARED);
    }

    void complete(long elapsedNanos, Outcome outcome, long source) {
        int outstanding = release();
        if (outstanding == 0 || outcome == Outcome.NEUTRAL) {
            return;
        }
        rotate(clock.getAsLong());
        window.updateAndGet(current -> current.record(outcome, Math.max(0, elapsedNanos),
                recoveryNanos, targetNanos, outstanding, source));
    }

    boolean canAwaitClaim(boolean entering) {
        Window sample = window.get();
        long now = clock.getAsLong();
        long state = admissionState.get();
        return state >= 0 && currentLimit(state) >= policy.initial()
                && now - sample.start() < windowNanos
                && (!entering || sample.success() >= SATURATED_MIN_SAMPLES)
                && sample.failed() == 0 && sample.slow() == 0 && sample.moderate() == 0
                && sample.duration() <= sample.success() * (targetNanos / 4.0)
                && (!hasCut || now - lastCut >= windowNanos);
    }

    Saturation lastSaturation() {
        return lastSaturation;
    }

    double baselineMillis() {
        return baselineNanos / 1_000_000.0;
    }

    double thresholdMillis() {
        return window.get().threshold() / 1_000_000.0;
    }

    double successfulRate() {
        return successfulRate;
    }

    int maximum() {
        return policy.maximum();
    }

    int limit() {
        rotate(clock.getAsLong());
        return currentLimit(admissionState.get());
    }

    int intakePercent() {
        return intakePercent(false);
    }

    int intakePercent(boolean earlyIntake) {
        return intake(earlyIntake, false).percent();
    }

    Intake intake(boolean earlyIntake, boolean holdRecovery) {
        long now = clock.getAsLong();
        rotate(now);
        long state = admissionState.get();
        int limit = currentLimit(state);
        int active = inFlight(state);
        var seen = window.get();
        boolean urgent = urgentCut && hasCut;
        int reference = Math.max(policy.initial(), cutReference);
        double age = Math.max(0.0, (double) (now - lastCut) / windowNanos);
        boolean reduced = hasCut && limit < reference;
        int base = Math.max(25, (int) (100L * Math.min(limit, reference) / reference));
        int restored = reduced && age < 4.0 ? Math.min(100, base + (int) (25.0 * Math.max(0.0, age - 1.0))) : 100;
        int live = liveIntakePercent(limit, active, seen, reduced && age < 4.0);
        int normal = Math.min(restored, live);
        int early = earlyIntake ? earlyIntakeShare(limit, active, seen, urgent, age) : 100;
        boolean pressure = urgent && reduced && active * 5L >= limit * 4L && Math.min(normal, early) > base;
        int baseline = holdRecovery && pressure ? base : normal;
        return new Intake(limit, active, baseline, Math.min(baseline, early), pressure);
    }

    synchronized long errorCuts() {
        return errorCuts;
    }

    synchronized long severeCuts() {
        return severeCuts;
    }

    synchronized long tailCuts() {
        return tailCuts;
    }

    private static int earlyIntakeShare(int limit, int active, Window seen, boolean urgent, double elapsedWindows) {
        int share = 100;
        if (urgent && elapsedWindows < 3.0) {
            share = Math.min(100, 50 + (int) (25.0 * Math.max(0.0, elapsedWindows - 1.0)));
        }
        long total = seen.total();
        if (total >= SATURATED_MIN_SAMPLES) {
            long success = seen.success();
            boolean halfCapacity = active * 2L >= limit || seen.peak() * 2L >= limit;
            if (seen.severe() * 20L > success || halfCapacity && seen.elevated() * 20L > success) {
                share = Math.min(share, 75);
            }
        }
        return share;
    }

    private int liveIntakePercent(int limit, int inFlight, Window seen, boolean activeCut) {
        int concurrencyShare;
        if (inFlight > limit) {
            concurrencyShare = 25;
        } else if (inFlight >= limit) {
            concurrencyShare = 50;
        } else if (inFlight * 5L >= limit * 4L) {
            concurrencyShare = 75;
        } else {
            concurrencyShare = 100;
        }
        int latencyShare = slowPressure ? 75 : 100;
        long total = seen.total();
        if (total >= SATURATED_MIN_SAMPLES) {
            long success = seen.success();
            boolean nearCapacity = inFlight * 5L >= limit * 4L || seen.peak() * 5L >= limit * 4L;
            int required = nearCapacity ? SATURATED_MIN_SAMPLES : policy.minSamples();
            if (seen.failed() * 10L >= total || seen.severe() * 2L > success) {
                latencyShare = Math.min(latencyShare, 50);
            } else if (total >= required && (nearCapacity || activeCut)
                    && (seen.severe() * 20L > success || seen.elevated() * 20L > success)) {
                latencyShare = Math.min(latencyShare, 75);
            }
        }
        return Math.min(concurrencyShare, latencyShare);
    }

    int inFlight() {
        return inFlight(admissionState.get());
    }

    private int release() {
        long current;
        int inFlight;
        do {
            current = admissionState.get();
            inFlight = inFlight(current);
            if (inFlight == 0) {
                return 0;
            }
        } while (!admissionState.compareAndSet(current, packAdmissionState(currentLimit(current), inFlight - 1)));
        return inFlight;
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
            Window sample;
            long elapsed;
            double nextBaseline;
            do {
                sample = window.get();
                elapsed = now - sample.start();
                if (elapsed < windowNanos) {
                    return;
                }
                nextBaseline = estimateBaseline(sample, elapsed);
            } while (!window.compareAndSet(sample, Window.empty(now, threshold(nextBaseline))));
            baselineNanos = nextBaseline;
            adjustLimit(sample, elapsed);
        } finally {
            rotating.set(false);
        }
    }

    private double estimateBaseline(Window sample, long elapsed) {
        if (elapsed - windowNanos >= windowNanos) {
            return Double.NaN;
        }
        if (sample.success() < policy.minSamples() || sample.failed() * 100 >= sample.total()
                || sample.slow() * 20 > sample.success()
                || sample.peak() * 5L >= currentLimit(admissionState.get()) * 4L) {
            return baselineNanos;
        }
        double mean = Math.min(targetNanos, sample.duration() / sample.success());
        return Double.isNaN(baselineNanos) ? mean : baselineNanos + (mean - baselineNanos) / 8.0;
    }

    private long threshold(double baseline) {
        return Double.isNaN(baseline) ? targetNanos : Math.max(targetNanos, (long) (baseline * 1.5));
    }

    private synchronized void adjustLimit(Window sample, long elapsed) {
        long overTarget = sample.slow();
        long overRecovery = overTarget + sample.moderate();
        long success = sample.success();
        long failed = sample.failed();
        long samples = sample.total();
        int limit = currentLimit(admissionState.get());
        boolean nearCapacity = sample.peak() * 5L >= limit * 4L;
        int required = nearCapacity ? SATURATED_MIN_SAMPLES : policy.minSamples();
        boolean stale = elapsed - windowNanos >= windowNanos;
        if (samples < required || stale) {
            if (stale) {
                urgentCut = false;
            }
            boolean cleanRecovery = !stale && limit < policy.initial() && success > 0
                    && failed == 0 && overRecovery == 0 && growthCooldown == 0;
            lowTrafficRecoveryWindows = cleanRecovery ? lowTrafficRecoveryWindows + 1 : 0;
            if (lowTrafficRecoveryWindows >= 3) {
                recover(false);
                lowTrafficRecoveryWindows = 0;
            }
            slowWindows = 0;
            slowPressure = false;
            healthyWindows = 0;
            rateBeforeGrowth = 0;
            growthCooldown = 0;
            latencyBeforeCut = 0;
            successfulRate = Double.NaN;
            return;
        }
        lowTrafficRecoveryWindows = 0;
        double previousRate = successfulRate;
        successfulRate = success * 1_000_000_000.0 / elapsed;
        if (rateBeforeGrowth > 0 && nearCapacity && successfulRate < rateBeforeGrowth * MIN_GAIN) {
            growthCooldown = 2;
        }
        rateBeforeGrowth = 0;
        boolean singleActivity = sample.pressureSource() >= 0;
        boolean emergency = failed * 10 >= samples || sample.severe() * 2 > success;
        boolean absoluteTail = sample.severe() * 20 > success;
        boolean improving = previousRate > 0 && successfulRate >= previousRate * MIN_GAIN;
        double mean = success == 0 ? 0 : sample.duration() / success;
        boolean unchangedDelay = latencyBeforeCut > 0 && mean >= latencyBeforeCut * 0.95
                && mean < latencyBeforeCut * 1.2;
        if (!singleActivity && emergency) {
            if (failed * 10 >= samples) {
                errorCuts++;
            } else {
                severeCuts++;
            }
            decrease(true, mean);
        } else if (!singleActivity && (absoluteTail
                || nearCapacity && sample.elevated() * 20 > success && !improving && !unchangedDelay)) {
            healthyWindows = 0;
            slowWindows++;
            if (slowWindows == 2) {
                if (absoluteTail) {
                    tailCuts++;
                }
                decrease(absoluteTail, mean);
            } else {
                slowPressure = true;
            }
        } else {
            slowWindows = 0;
            slowPressure = false;
            if (overTarget * 20 <= success) {
                latencyBeforeCut = 0;
                if (failed == 0 && sample.severe() == 0) {
                    urgentCut = false;
                }
            }
            if (growthCooldown > 0) {
                growthCooldown--;
                healthyWindows = 0;
                return;
            }
            if ((nearCapacity || limit < policy.initial()) && failed * 100 < samples && overRecovery * 100 <= success) {
                healthyWindows++;
                boolean clean = overTarget == 0 && failed == 0;
                if (clean || healthyWindows == 2) {
                    recover(nearCapacity);
                }
            } else {
                healthyWindows = 0;
            }
        }
    }

    private synchronized void decrease(boolean urgent, double mean) {
        int limit = currentLimit(admissionState.get());
        long now = clock.getAsLong();
        int reference = Math.max(policy.initial(), limit);
        cutReference = !hasCut || (double) (now - lastCut) / windowNanos >= 4.0
                ? reference : Math.max(cutReference, reference);
        if (urgent) {
            urgentCut = true;
        }
        lastCut = now;
        hasCut = true;
        long reduced = urgent ? limit * 4L / 5 : limit * 9L / 10;
        setLimit(Math.max(policy.minimum(), (int) reduced));
        latencyBeforeCut = mean;
        growthCooldown = 0;
        healthyWindows = 0;
        slowWindows = 0;
        slowPressure = false;
    }

    private synchronized void recover(boolean nearCapacity) {
        int limit = currentLimit(admissionState.get());
        long step = (limit + 9L) / 10;
        int ceiling = nearCapacity ? policy.maximum() : policy.initial();
        int next = (int) Math.min(ceiling, limit + step);
        if (nearCapacity && next > limit) {
            rateBeforeGrowth = successfulRate;
        }
        setLimit(next);
        urgentCut = false;
        healthyWindows = 0;
    }

    private void setLimit(int limit) {
        admissionState.getAndUpdate(current -> (current & RETIRED) | packAdmissionState(limit, inFlight(current)));
    }

    private record Window(long start, long threshold, long success, long moderate, long slow, long elevated,
                          long severe, long failed, int peak, double duration, long pressureSource) {
        private static Window empty(long start, long threshold) {
            return new Window(start, threshold, 0, 0, 0, 0, 0, 0, 0, 0, NO_PRESSURE);
        }

        private long total() {
            return success + failed;
        }

        private long markPressure(long source) {
            return pressureSource == NO_PRESSURE || source == pressureSource ? source : SHARED;
        }

        private Window record(Outcome outcome, long elapsed, long recovery, long target, int outstanding, long source) {
            int highWater = Math.max(peak, outstanding);
            if (outcome == Outcome.FAILURE) {
                return new Window(start, threshold, success, moderate, slow, elevated, severe, failed + 1,
                        highWater, duration, markPressure(source));
            }
            boolean above = elapsed > target;
            return new Window(start, threshold, success + 1,
                    !above && elapsed > recovery ? moderate + 1 : moderate,
                    above ? slow + 1 : slow, elapsed > threshold ? elevated + 1 : elevated,
                    above && elapsed - target > target ? severe + 1 : severe, failed,
                    highWater, duration + elapsed, elapsed > threshold ? markPressure(source) : pressureSource);
        }
    }
}
