package com.mall.common.util;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class PendingAgeCorrelator {
    private static final long BACKWARD_TOLERANCE_MS = 15L;
    private static final long FORWARD_TOLERANCE_MS = 50L;
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final int MAX_TRACKED_ROWS = 16;

    private final long maxAgeNanos;
    private final long staleNanos;
    private State previous;
    private State lastAnchor;
    private ShiftState unverifiedShift = ShiftState.NONE;

    public PendingAgeCorrelator(long maxAgeMillis, long staleNanos) {
        if (maxAgeMillis < 0 || staleNanos < 0) {
            throw new IllegalArgumentException("Clock correlation thresholds must be non-negative");
        }
        this.maxAgeNanos = maxAgeMillis * NANOS_PER_MILLI;
        this.staleNanos = staleNanos;
    }

    public record RawSample(
            long queryStartMillis,
            long sampleEndMillis,
            String oldestId,
            Long oldestAcceptedMillis,
            Long queryStartAgeMillis,
            Long sampleEndAgeMillis) {

        public static RawSample empty(long queryStartMillis, long sampleEndMillis) {
            return new RawSample(queryStartMillis, sampleEndMillis, null, null, null, null);
        }

        public static RawSample pending(long queryStartMillis, long sampleEndMillis, String oldestId,
                long oldestAcceptedMillis, long queryStartAgeMillis, long sampleEndAgeMillis) {
            return new RawSample(queryStartMillis, sampleEndMillis, Objects.requireNonNull(oldestId),
                    oldestAcceptedMillis, queryStartAgeMillis, sampleEndAgeMillis);
        }

        public boolean hasPending() {
            return oldestId != null;
        }
    }

    public enum Anomaly {
        CROSS_TX_SKEW,
        CLOCK_BACKWARD,
        CLOCK_FORWARD,
        SCHEDULE_DELAY,
        UNCALIBRATED
    }

    public record Evaluation(
            long rawAgeMillis,
            long effectiveAgeMillis,
            long clockShiftMillis,
            long sampleDurationMillis,
            long backwardAdjustmentMillis,
            boolean staleGap,
            boolean uncalibrated,
            List<Anomaly> anomalies) { }

    private enum ShiftDirection {
        NONE,
        BACKWARD,
        FORWARD,
        OSCILLATING
    }

    private record ShiftState(
            ShiftDirection direction,
            long magnitudeMillis,
            long preStepCeilingDbMillis,
            long preStepOldestBornLowerNanos) {
        private static final ShiftState NONE =
                new ShiftState(ShiftDirection.NONE, 0L, Long.MIN_VALUE, Long.MIN_VALUE);

        private static ShiftState oscillating(long ceilingDbMillis) {
            return new ShiftState(ShiftDirection.OSCILLATING, 0L, ceilingDbMillis, Long.MIN_VALUE);
        }

        private boolean requiresDrain() {
            return direction == ShiftDirection.BACKWARD || direction == ShiftDirection.OSCILLATING;
        }
    }

    private record State(
            long startedNanos,
            long finishedNanos,
            long dbNowMillis,
            String oldestId,
            long oldestBornLowerNanos,
            long lastEffectiveAgeMillis,
            ShiftState shift,
            Map<String, Long> trackedBornLowerNanos) { }

    public synchronized void reset() {
        previous = null;
        lastAnchor = null;
        unverifiedShift = ShiftState.NONE;
    }

    public synchronized void onSampleFailure() {
        if (previous != null) {
            lastAnchor = previous;
            if (previous.shift().requiresDrain()) {
                unverifiedShift = mergeUnverified(unverifiedShift, previous.shift());
            }
        }
        previous = null;
    }

    public synchronized Evaluation evaluate(long startedNanos, long finishedNanos, RawSample raw) {
        Objects.requireNonNull(raw, "raw sample is required");
        long endNanos = Math.max(startedNanos, finishedNanos);
        long sampleDurationNanos = endNanos - startedNanos;
        long sampleDurationMs = sampleDurationNanos / NANOS_PER_MILLI;
        long rawAgeMs = raw.hasPending() ? Objects.requireNonNull(raw.sampleEndAgeMillis()) : 0L;
        var anomalies = new ArrayList<Anomaly>();
        if (raw.hasPending() && raw.queryStartAgeMillis() != null
                && raw.queryStartAgeMillis() < 0 && rawAgeMs >= 0) {
            anomalies.add(Anomaly.CROSS_TX_SKEW);
        }
        State prev = previous;
        boolean staleGap = prev != null && startedNanos - prev.startedNanos() > staleNanos;
        boolean sampleTooSlow = sampleDurationNanos > maxAgeNanos;
        if (staleGap || sampleTooSlow) {
            anomalies.add(Anomaly.SCHEDULE_DELAY);
        }
        if (sampleTooSlow) {
            if (prev != null) {
                lastAnchor = prev;
                if (prev.shift().requiresDrain()) {
                    unverifiedShift = mergeUnverified(unverifiedShift, prev.shift());
                }
            }
            previous = null;
            anomalies.add(Anomaly.UNCALIBRATED);
            return new Evaluation(rawAgeMs, -1L, 0L, sampleDurationMs, 0L, staleGap, true, List.copyOf(anomalies));
        }
        if (prev == null || staleGap) {
            return evaluateUncalibrated(startedNanos, endNanos, raw, rawAgeMs, sampleDurationMs, staleGap, anomalies, prev);
        }
        long monoGapMinMs = Math.max(0L, (startedNanos - prev.finishedNanos()) / NANOS_PER_MILLI);
        long monoGapMaxMs = Math.max(0L, (endNanos - prev.startedNanos()) / NANOS_PER_MILLI);
        long dbElapsedMs = raw.sampleEndMillis() - prev.dbNowMillis();
        long forwardToleranceMs = Math.max(FORWARD_TOLERANCE_MS, monoGapMaxMs / 4L);
        boolean backwardDetected = dbElapsedMs < monoGapMinMs - BACKWARD_TOLERANCE_MS
                || prev.shift().direction() == ShiftDirection.NONE && raw.hasPending() && rawAgeMs < 0 && dbElapsedMs < monoGapMaxMs;
        boolean forwardDetected = !backwardDetected && dbElapsedMs > monoGapMaxMs + forwardToleranceMs;
        long clockShiftMs = 0L;
        ShiftState nextShift = prev.shift();
        long boundaryDbMs = saturatingAdd(prev.dbNowMillis(), monoGapMaxMs);
        long preStepOldestBornLower = prev.lastEffectiveAgeMillis() < 0
                ? Long.MIN_VALUE
                : prev.startedNanos() - prev.lastEffectiveAgeMillis() * NANOS_PER_MILLI;
        if (backwardDetected) {
            anomalies.add(Anomaly.CLOCK_BACKWARD);
            clockShiftMs = Math.min(-1L, dbElapsedMs - monoGapMinMs);
            long stepUpper = Math.max(0L, monoGapMaxMs - dbElapsedMs);
            nextShift = combineBackward(prev.shift(), stepUpper, boundaryDbMs, preStepOldestBornLower);
        } else if (forwardDetected) {
            anomalies.add(Anomaly.CLOCK_FORWARD);
            clockShiftMs = Math.max(1L, dbElapsedMs - monoGapMaxMs);
            long stepLower = Math.max(0L, dbElapsedMs - monoGapMaxMs);
            nextShift = combineForward(prev.shift(), stepLower, boundaryDbMs);
        }
        if (!raw.hasPending()) {
            unverifiedShift = ShiftState.NONE;
            State emptyState = new State(startedNanos, endNanos, raw.sampleEndMillis(), null, Long.MIN_VALUE, 0L,
                    ShiftState.NONE, Map.of());
            previous = emptyState;
            lastAnchor = emptyState;
            return new Evaluation(0L, 0L, clockShiftMs, sampleDurationMs, 0L, staleGap, false, List.copyOf(anomalies));
        }
        Long knownBorn = lookupBornLower(prev, raw.oldestId());
        long knownRowAgeMs = knownBorn != null ? Math.max(0L, (endNanos - knownBorn) / NANOS_PER_MILLI) : -1L;
        long effectiveAgeMs;
        long backwardAdjustmentMs = 0L;
        boolean uncalibrated = false;
        ShiftState storedShift = nextShift;
        switch (nextShift.direction()) {
            case OSCILLATING -> {
                if (!backwardDetected && !forwardDetected
                        && raw.oldestAcceptedMillis() != null
                        && raw.oldestAcceptedMillis() > nextShift.preStepCeilingDbMillis()
                        && rawAgeMs >= 0) {
                    storedShift = ShiftState.NONE;
                    effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs;
                } else {
                    effectiveAgeMs = -1L;
                    uncalibrated = true;
                    anomalies.add(Anomaly.UNCALIBRATED);
                }
            }
            case BACKWARD -> {
                if (raw.oldestAcceptedMillis() != null && raw.oldestAcceptedMillis() > nextShift.preStepCeilingDbMillis()) {
                    storedShift = ShiftState.NONE;
                    if (rawAgeMs < 0) {
                        effectiveAgeMs = -1L;
                        uncalibrated = true;
                        anomalies.add(Anomaly.UNCALIBRATED);
                    } else {
                        effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs;
                    }
                } else {
                    long reconstructed = saturatingAdd(rawAgeMs, nextShift.magnitudeMillis());
                    if (reconstructed < 0) {
                        effectiveAgeMs = -1L;
                        uncalibrated = true;
                        anomalies.add(Anomaly.UNCALIBRATED);
                    } else {
                        long bounded = reconstructed;
                        if (nextShift.preStepOldestBornLowerNanos() != Long.MIN_VALUE) {
                            long preStepBound = Math.max(0L,
                                    (endNanos - nextShift.preStepOldestBornLowerNanos()) / NANOS_PER_MILLI);
                            bounded = Math.min(reconstructed, Math.max(Math.max(0L, rawAgeMs), preStepBound));
                        }
                        effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(bounded, knownRowAgeMs) : bounded;
                        backwardAdjustmentMs = nextShift.magnitudeMillis();
                    }
                }
            }
            case FORWARD -> {
                if (rawAgeMs < 0) {
                    effectiveAgeMs = -1L;
                    uncalibrated = true;
                    anomalies.add(Anomaly.UNCALIBRATED);
                } else if (raw.oldestAcceptedMillis() != null
                        && raw.oldestAcceptedMillis() > nextShift.preStepCeilingDbMillis()) {
                    storedShift = ShiftState.NONE;
                    effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs;
                } else {
                    long reconstructed = rawAgeMs >= nextShift.magnitudeMillis()
                            ? rawAgeMs - nextShift.magnitudeMillis()
                            : rawAgeMs;
                    effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(reconstructed, knownRowAgeMs) : reconstructed;
                }
            }
            case NONE -> {
                if (rawAgeMs < 0) {
                    effectiveAgeMs = -1L;
                    uncalibrated = true;
                    anomalies.add(Anomaly.UNCALIBRATED);
                } else {
                    effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs;
                }
            }
            default -> throw new IllegalStateException("Unexpected clock shift direction: " + nextShift.direction());
        }
        long bornLower = effectiveAgeMs < 0
                ? Long.MIN_VALUE
                : knownBorn != null ? knownBorn : startedNanos - effectiveAgeMs * NANOS_PER_MILLI;
        Map<String, Long> nextTracked = updateTracked(prev.trackedBornLowerNanos(), raw.oldestId(), bornLower);
        State nextState = new State(startedNanos, endNanos, raw.sampleEndMillis(), raw.oldestId(),
                bornLower, effectiveAgeMs, storedShift, nextTracked);
        previous = nextState;
        lastAnchor = nextState;
        return new Evaluation(rawAgeMs, effectiveAgeMs, clockShiftMs, sampleDurationMs, backwardAdjustmentMs,
                staleGap, uncalibrated, List.copyOf(anomalies));
    }

    private Evaluation evaluateUncalibrated(long startedNanos, long endNanos, RawSample raw, long rawAgeMs,
            long sampleDurationMs, boolean staleGap, List<Anomaly> anomalies, State prev) {
        State anchor = prev != null ? prev : lastAnchor;
        ShiftState activeUnverified = mergeUnverified(unverifiedShift, anchor == null ? ShiftState.NONE : anchor.shift());
        if (!raw.hasPending()) {
            unverifiedShift = ShiftState.NONE;
            State emptyState = new State(startedNanos, endNanos, raw.sampleEndMillis(), null, Long.MIN_VALUE, 0L,
                    ShiftState.NONE, Map.of());
            previous = emptyState;
            lastAnchor = emptyState;
            return new Evaluation(0L, 0L, 0L, sampleDurationMs, 0L, staleGap, false, List.copyOf(anomalies));
        }
        Long knownBorn = anchor == null ? null : lookupBornLower(anchor, raw.oldestId());
        long knownRowAgeMs = knownBorn != null ? Math.max(0L, (endNanos - knownBorn) / NANOS_PER_MILLI) : -1L;
        boolean backwardAcrossGap = false;
        long gapClockShiftMs = 0L;
        long gapStepUpper = 0L;
        long gapBoundaryDbMs = Long.MIN_VALUE;
        long anchorPreStepBornLower = Long.MIN_VALUE;
        if (anchor != null) {
            long monoGapMinMs = Math.max(0L, (startedNanos - anchor.finishedNanos()) / NANOS_PER_MILLI);
            long monoGapMaxMs = Math.max(0L, (endNanos - anchor.startedNanos()) / NANOS_PER_MILLI);
            long dbElapsedMs = raw.sampleEndMillis() - anchor.dbNowMillis();
            long backwardToleranceMs = Math.max(BACKWARD_TOLERANCE_MS, monoGapMaxMs / 100L);
            backwardAcrossGap = dbElapsedMs < monoGapMinMs - backwardToleranceMs
                    || rawAgeMs < 0 && dbElapsedMs < monoGapMaxMs;
            if (backwardAcrossGap) {
                gapClockShiftMs = Math.min(-1L, dbElapsedMs - monoGapMinMs);
                gapStepUpper = Math.max(0L, monoGapMaxMs - dbElapsedMs);
                gapBoundaryDbMs = saturatingAdd(anchor.dbNowMillis(), monoGapMaxMs);
                anchorPreStepBornLower = anchor.lastEffectiveAgeMillis() < 0
                        ? Long.MIN_VALUE
                        : anchor.startedNanos() - anchor.lastEffectiveAgeMillis() * NANOS_PER_MILLI;
            }
        }
        if (activeUnverified.requiresDrain()) {
            if (!backwardAcrossGap
                    && raw.oldestAcceptedMillis() != null
                    && raw.oldestAcceptedMillis() > activeUnverified.preStepCeilingDbMillis()
                    && rawAgeMs >= 0) {
                unverifiedShift = ShiftState.NONE;
            } else {
                ShiftState preserved = activeUnverified;
                if (backwardAcrossGap) {
                    anomalies.add(Anomaly.CLOCK_BACKWARD);
                    preserved = combineBackward(activeUnverified, gapStepUpper, gapBoundaryDbMs, anchorPreStepBornLower);
                }
                unverifiedShift = preserved;
                previous = null;
                anomalies.add(Anomaly.UNCALIBRATED);
                return new Evaluation(rawAgeMs, -1L, gapClockShiftMs, sampleDurationMs,
                        preserved.direction() == ShiftDirection.BACKWARD ? preserved.magnitudeMillis() : 0L,
                        staleGap, true, List.copyOf(anomalies));
            }
        }
        if (backwardAcrossGap) {
            anomalies.add(Anomaly.CLOCK_BACKWARD);
            ShiftState gapShift = combineBackward(anchor.shift(), gapStepUpper, gapBoundaryDbMs, anchorPreStepBornLower);
            if (rawAgeMs < 0) {
                unverifiedShift = gapShift;
                previous = null;
                anomalies.add(Anomaly.UNCALIBRATED);
                return new Evaluation(rawAgeMs, -1L, gapClockShiftMs, sampleDurationMs,
                        gapShift.direction() == ShiftDirection.BACKWARD ? gapShift.magnitudeMillis() : 0L,
                        staleGap, true, List.copyOf(anomalies));
            }
            if (gapShift.direction() == ShiftDirection.OSCILLATING) {
                unverifiedShift = gapShift;
                previous = null;
                anomalies.add(Anomaly.UNCALIBRATED);
                return new Evaluation(rawAgeMs, -1L, gapClockShiftMs, sampleDurationMs, 0L,
                        staleGap, true, List.copyOf(anomalies));
            }
            boolean drainedPastCeiling = raw.oldestAcceptedMillis() != null
                    && raw.oldestAcceptedMillis() > gapShift.preStepCeilingDbMillis();
            ShiftState storedShift = drainedPastCeiling ? ShiftState.NONE : gapShift;
            long effectiveAgeMs;
            long backwardAdjustmentMs = 0L;
            if (drainedPastCeiling) {
                effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs;
            } else {
                long reconstructed = saturatingAdd(rawAgeMs, gapShift.magnitudeMillis());
                long bounded = reconstructed;
                if (gapShift.preStepOldestBornLowerNanos() != Long.MIN_VALUE) {
                    long preStepBound = Math.max(0L,
                            (endNanos - gapShift.preStepOldestBornLowerNanos()) / NANOS_PER_MILLI);
                    bounded = Math.min(reconstructed, Math.max(rawAgeMs, preStepBound));
                }
                effectiveAgeMs = knownRowAgeMs >= 0 ? Math.max(bounded, knownRowAgeMs) : bounded;
                backwardAdjustmentMs = gapShift.magnitudeMillis();
            }
            long bornLower = knownBorn != null ? knownBorn : startedNanos - effectiveAgeMs * NANOS_PER_MILLI;
            Map<String, Long> tracked = updateTracked(anchor.trackedBornLowerNanos(), raw.oldestId(), bornLower);
            State nextState = new State(startedNanos, endNanos, raw.sampleEndMillis(), raw.oldestId(),
                    bornLower, effectiveAgeMs, storedShift, tracked);
            previous = nextState;
            lastAnchor = nextState;
            return new Evaluation(rawAgeMs, effectiveAgeMs, gapClockShiftMs, sampleDurationMs, backwardAdjustmentMs,
                    staleGap, false, List.copyOf(anomalies));
        }
        boolean uncalibrated = rawAgeMs < 0;
        long effectiveAgeMs = uncalibrated ? -1L : (knownRowAgeMs >= 0 ? Math.max(rawAgeMs, knownRowAgeMs) : rawAgeMs);
        if (uncalibrated) {
            anomalies.add(Anomaly.UNCALIBRATED);
        }
        long bornLower = uncalibrated ? Long.MIN_VALUE
                : knownBorn != null ? knownBorn : startedNanos - effectiveAgeMs * NANOS_PER_MILLI;
        Map<String, Long> baseTracked = anchor == null ? Map.of() : anchor.trackedBornLowerNanos();
        Map<String, Long> tracked = updateTracked(baseTracked, raw.oldestId(), bornLower);
        State nextState = new State(startedNanos, endNanos, raw.sampleEndMillis(), raw.oldestId(),
                bornLower, effectiveAgeMs, ShiftState.NONE, tracked);
        previous = nextState;
        lastAnchor = nextState;
        return new Evaluation(rawAgeMs, effectiveAgeMs, 0L, sampleDurationMs, 0L,
                staleGap, uncalibrated, List.copyOf(anomalies));
    }

    private static Long lookupBornLower(State state, String oldestId) {
        Long tracked = state.trackedBornLowerNanos().get(oldestId);
        if (tracked != null) {
            return tracked;
        }
        if (oldestId.equals(state.oldestId()) && state.oldestBornLowerNanos() != Long.MIN_VALUE) {
            return state.oldestBornLowerNanos();
        }
        return null;
    }

    private static Map<String, Long> updateTracked(Map<String, Long> existing, String oldestId, long bornLower) {
        var next = new LinkedHashMap<String, Long>(existing);
        if (bornLower != Long.MIN_VALUE) {
            next.merge(oldestId, bornLower, Math::min);
            while (next.size() > MAX_TRACKED_ROWS) {
                var iterator = next.entrySet().iterator();
                iterator.next();
                iterator.remove();
            }
        }
        return Map.copyOf(next);
    }

    private static ShiftState mergeUnverified(ShiftState left, ShiftState right) {
        if (!left.requiresDrain()) {
            return right.requiresDrain() ? right : ShiftState.NONE;
        }
        if (!right.requiresDrain()) {
            return left;
        }
        long ceiling = Math.max(left.preStepCeilingDbMillis(), right.preStepCeilingDbMillis());
        if (left.direction() == ShiftDirection.OSCILLATING || right.direction() == ShiftDirection.OSCILLATING) {
            return ShiftState.oscillating(ceiling);
        }
        long bornLower = combineBornLower(left.preStepOldestBornLowerNanos(), right.preStepOldestBornLowerNanos());
        return new ShiftState(ShiftDirection.BACKWARD,
                Math.max(left.magnitudeMillis(), right.magnitudeMillis()), ceiling, bornLower);
    }

    private static ShiftState combineBackward(ShiftState existing, long stepUpper, long boundaryDbMs,
            long preStepOldestBornLower) {
        return switch (existing.direction()) {
            case NONE -> new ShiftState(ShiftDirection.BACKWARD, stepUpper, boundaryDbMs, preStepOldestBornLower);
            case BACKWARD -> new ShiftState(ShiftDirection.BACKWARD,
                    saturatingAdd(existing.magnitudeMillis(), stepUpper),
                    Math.max(existing.preStepCeilingDbMillis(), boundaryDbMs),
                    combineBornLower(existing.preStepOldestBornLowerNanos(), preStepOldestBornLower));
            case FORWARD, OSCILLATING -> ShiftState.oscillating(
                    Math.max(existing.preStepCeilingDbMillis(), boundaryDbMs));
        };
    }

    private static ShiftState combineForward(ShiftState existing, long stepLower, long boundaryDbMs) {
        return switch (existing.direction()) {
            case NONE -> new ShiftState(ShiftDirection.FORWARD, stepLower, boundaryDbMs, Long.MIN_VALUE);
            case FORWARD -> new ShiftState(ShiftDirection.FORWARD,
                    saturatingAdd(existing.magnitudeMillis(), stepLower),
                    Math.max(existing.preStepCeilingDbMillis(), boundaryDbMs), Long.MIN_VALUE);
            case BACKWARD, OSCILLATING -> ShiftState.oscillating(
                    Math.max(existing.preStepCeilingDbMillis(), boundaryDbMs));
        };
    }

    private static long combineBornLower(long left, long right) {
        if (left == Long.MIN_VALUE) {
            return right;
        }
        if (right == Long.MIN_VALUE) {
            return left;
        }
        return Math.min(left, right);
    }

    private static long saturatingAdd(long left, long right) {
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException overflow) {
            return right >= 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
    }
}
