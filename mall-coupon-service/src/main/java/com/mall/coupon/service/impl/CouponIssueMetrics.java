package com.mall.coupon.service.impl;

import com.mall.common.util.PendingAgeCorrelator.Anomaly;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
public final class CouponIssueMetrics {
    private final Map<String, Counter> counters = new HashMap<>();
    private final Counter expeditedCredits;
    private final Counter expeditedReplays;
    private final Map<String, Timer> durations = new HashMap<>();
    private final Map<Anomaly, Counter> clockAnomalies = new EnumMap<>(Anomaly.class);
    private final DistributionSummary admissionBatches;
    private final DistributionSummary deliveryBatches;
    private final DistributionSummary wideAdmissions;
    private volatile long pending = -1;
    private volatile long oldest = -1;
    private volatile long rawOldest = -1;
    private volatile long clockShift;
    private volatile long sampleDuration;
    private volatile long sampledAt;

    public CouponIssueMetrics(MeterRegistry registry) {
        wideAdmissions = registry.summary("mall.coupon.issue.batch.wide", "threshold", "64");
        admissionBatches = registry.summary("mall.coupon.issue.batch.size", "phase", "admission");
        deliveryBatches = registry.summary("mall.coupon.issue.batch.size", "phase", "delivery");
        Gauge.builder("mall.coupon.issue.pending", this, view -> view.pending).register(registry);
        Gauge.builder("mall.coupon.issue.oldest.pending.ms", this, view -> view.oldest).register(registry);
        Gauge.builder("mall.coupon.issue.oldest.pending.raw.ms", this, view -> view.rawOldest).register(registry);
        Gauge.builder("mall.coupon.issue.clock.shift.ms", this, view -> view.clockShift).register(registry);
        Gauge.builder("mall.coupon.issue.sample.duration.ms", this, view -> view.sampleDuration).register(registry);
        Gauge.builder("mall.coupon.issue.sample.timestamp.seconds", this, view -> view.sampledAt).register(registry);
        for (var outcome : List.of("accepted", "key_reused", "delivered", "replayed", "conflict", "dispatch_failed",
                "dispatch_created", "dispatch_decoded",
                "cleanup_failed", "recovery_error", "retry", "sampling_error", "reindexed", "throttled", "sentinel_rejected",
                "linger_target", "linger_deadline", "linger_interrupted",
                "admission_overflow", "admission_timeout", "admission_split", "admission_wallet_failed", "shard_failed",
                "confirmation_clock_deferred", "confirmation_clock_rescheduled", "recovery_clock_rescheduled")) {
            counters.put(outcome, registry.counter("mall.coupon.issue.operations", "outcome", outcome));
        }
        expeditedCredits = expediteCounter(registry, "credited");
        expeditedReplays = expediteCounter(registry, "replayed");
        for (var anomaly : Anomaly.values()) {
            clockAnomalies.put(anomaly, registry.counter("mall.coupon.issue.clock.anomalies", "kind", anomalyTag(anomaly)));
        }
        for (var stage : List.of("admission_queue", "admission", "wallet", "eviction", "confirm")) {
            durations.put(stage, Timer.builder("mall.coupon.issue.stage").tag("phase", stage)
                    .publishPercentileHistogram().register(registry));
        }
        for (var phase : List.of("admission_wallet", "admission_linger", "admission_gate", "confirmation_gate",
                "admission_locked", "confirmation_locked", "admission_prelock", "confirmation_turn", "confirmation_join")) {
            durations.put(phase, Timer.builder("mall.coupon.issue.wait").tag("phase", phase)
                    .serviceLevelObjectives(Duration.ofMillis(5), Duration.ofMillis(20),
                            Duration.ofMillis(100), Duration.ofMillis(500)).register(registry));
        }
    }

    private static String anomalyTag(Anomaly anomaly) {
        return switch (anomaly) {
            case CROSS_TX_SKEW -> "cross_tx";
            case CLOCK_BACKWARD -> "backward";
            case CLOCK_FORWARD -> "forward";
            case SCHEDULE_DELAY -> "schedule_delay";
            case UNCALIBRATED -> "uncalibrated";
        };
    }

    void admissionBatch(int size) {
        admissionBatches.record(size);
        if (size > 64) {
            wideAdmissions.record(size);
        }
    }

    void deliveryBatch(int size) {
        deliveryBatches.record(size);
    }

    public void observation(long count, long age) {
        observation(count, age, age, 0L, List.of());
    }

    public void observation(long count, long effectiveAge, long rawAge, long shift, List<Anomaly> anomalies) {
        observation(count, effectiveAge, rawAge, shift, 0L, anomalies);
    }

    public void observation(long count, long effectiveAge, long rawAge, long shift, long duration, List<Anomaly> anomalies) {
        pending = count;
        oldest = effectiveAge;
        rawOldest = rawAge;
        clockShift = shift;
        sampleDuration = duration;
        for (var anomaly : anomalies) {
            clockAnomalies.get(anomaly).increment();
        }
        sampledAt = System.currentTimeMillis() / 1000;
    }

    void observeDispatchSource(boolean prepared) {
        try {
            record(prepared ? "dispatch_created" : "dispatch_decoded", 1);
        } catch (RuntimeException unavailable) {
            return;
        }
    }

    public void record(String outcome, int size) {
        if (size > 0) {
            counters.get(outcome).increment(size);
        }
    }

    static Counter expediteCounter(MeterRegistry registry, String outcome) {
        if (registry == null) {
            return null;
        }
        try {
            return registry.counter(CouponIssueExpediteService.OPERATIONS_METRIC, "outcome", outcome);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    void expediteConfirmation(int credited) {
        Counter counter = credited == 1 ? expeditedCredits : expeditedReplays;
        if (counter != null) {
            try {
                counter.increment();
            } catch (RuntimeException ignored) {
                return;
            }
        }
    }

    void observeBatchWait(String outcome, long start) {
        observeWait("admission_linger", start);
        try {
            record(outcome, 1);
        } catch (RuntimeException ignored) {
        }
    }

    void observeTransactionTail(String phase) {
        if (TransactionSynchronizationManager.isSynchronizationActive()
                && TransactionSynchronizationManager.isActualTransactionActive()) {
            long start = System.nanoTime();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCompletion(int status) {
                    observeWait(phase, start);
                }
            });
        }
    }

    void observeConfirmationWait(boolean leader, long elapsed) {
        try {
            durations.get(leader ? "confirmation_turn" : "confirmation_join").record(elapsed, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    void observeWait(String phase, long start) {
        try {
            duration(phase, start);
        } catch (RuntimeException ignored) {
        }
    }

    public void duration(String phase, long start) {
        durations.get(phase).record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }
}
