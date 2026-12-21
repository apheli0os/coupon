package com.mall.seckill.service;

import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.exception.BizException;
import com.mall.common.util.PendingAgeCorrelator;
import com.mall.common.util.PendingAgeCorrelator.Anomaly;
import com.mall.common.util.PendingAgeCorrelator.Evaluation;
import com.mall.common.util.PendingAgeCorrelator.RawSample;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

@Component
public final class AdmissionBacklog {
    private static final int ISOLATION_LIMIT = 256;
    private final AdmissionMapper rows;
    private final long maxAgeMs;
    private final long staleNanos;
    private final boolean accepting;
    private final boolean enforcing;
    private final LongSupplier nanoClock;
    private final PendingAgeCorrelator correlator;
    private final Counter rejections;
    private final Counter sampleErrors;
    private final Map<Anomaly, Counter> anomalyCounters;
    private volatile Sample last = Sample.unavailable(0);

    private record Sample(
            long age,
            long rawAge,
            long clockShift,
            long sampleDuration,
            long started,
            int healthy,
            Set<Long> blocked,
            Set<Long> previous,
            Set<Long> earlier) {
        static Sample unavailable(long started) {
            return new Sample(-1, -1, 0, 0, started, 0, Set.of(), Set.of(), Set.of());
        }

        boolean isolated(long activity) {
            return blocked.contains(activity) || previous.contains(activity) || earlier.contains(activity);
        }
    }

    @Autowired
    public AdmissionBacklog(AdmissionMapper rows, MeterRegistry metrics,
            @Value("${mall.seckill.admission.max-age:750ms}") Duration maxAge,
            @Value("${mall.seckill.admission.stale-after:750ms}") Duration staleAfter,
            @Value("${mall.seckill.admission-accepting:true}") boolean accepting, Environment environment) {
        this(rows, metrics, maxAge, staleAfter, accepting, environment, System::nanoTime);
    }

    AdmissionBacklog(AdmissionMapper rows, MeterRegistry metrics, Duration maxAge, Duration staleAfter,
            boolean accepting, Environment environment, LongSupplier nanoClock) {
        this.rows = rows;
        this.maxAgeMs = maxAge.toMillis();
        this.staleNanos = staleAfter.toNanos();
        this.accepting = accepting;
        this.nanoClock = nanoClock == null ? System::nanoTime : nanoClock;
        this.correlator = new PendingAgeCorrelator(Math.max(0L, this.maxAgeMs), Math.max(0L, this.staleNanos));
        enforcing = !Set.of(environment.getActiveProfiles()).equals(Set.of("dev", "bench-raw"));
        this.rejections = metrics.counter("mall.seckill.admission.backlog.rejected");
        this.sampleErrors = metrics.counter("mall.seckill.admission.backlog.sample.errors");
        var counters = new EnumMap<Anomaly, Counter>(Anomaly.class);
        for (var anomaly : Anomaly.values()) {
            counters.put(anomaly, metrics.counter("mall.seckill.admission.clock.anomalies", "kind", anomalyTag(anomaly)));
        }
        this.anomalyCounters = counters;
        Gauge.builder("mall.seckill.admission.oldest.pending.ms", this, backlog -> backlog.last.age()).register(metrics);
        Gauge.builder("mall.seckill.admission.oldest.pending.raw.ms", this, backlog -> backlog.last.rawAge()).register(metrics);
        Gauge.builder("mall.seckill.admission.clock.shift.ms", this, backlog -> backlog.last.clockShift()).register(metrics);
        Gauge.builder("mall.seckill.admission.sample.duration.ms", this, backlog -> backlog.last.sampleDuration()).register(metrics);
        Gauge.builder("mall.seckill.admission.isolated.scopes", this, backlog -> backlog.last.blocked().size()).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.admitting", this,
                backlog -> backlog.permits(this.nanoClock.getAsLong()) ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.enforcing", this,
                backlog -> backlog.enforcing ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.healthy", this,
                backlog -> backlog.healthy(this.nanoClock.getAsLong()) ? 1 : 0).register(metrics);
    }

    @Scheduled(fixedDelayString = "${mall.seckill.admission.poll-ms:250}")
    public void sample() {
        sample(nanoClock.getAsLong(), nanoClock);
    }

    void sample(long started) {
        sample(started, () -> started);
    }

    void sample(long started, LongSupplier completionClock) {
        try {
            AdmissionMapper.BacklogSample raw = Objects.requireNonNull(rows.sampleBacklog(), "Missing backlog sample");
            long finished = Math.max(started, completionClock.getAsLong());
            Evaluation eval = correlator.evaluate(started, finished, toRawSample(raw));
            for (var anomaly : eval.anomalies()) {
                anomalyCounters.get(anomaly).increment();
            }
            Sample previous = last;
            long age = eval.effectiveAgeMillis();
            var blocked = age > maxAgeMs ? verifiedIsolation(eval.backwardAdjustmentMillis()) : Set.<Long>of();
            int streak = started - previous.started() <= staleNanos ? previous.healthy() : 0;
            boolean healthy = !eval.uncalibrated() && age >= 0 && (age <= maxAgeMs || !blocked.isEmpty());
            last = new Sample(age, eval.rawAgeMillis(), eval.clockShiftMillis(), eval.sampleDurationMillis(),
                    started, healthy ? Math.min(3, streak + 1) : 0, blocked, previous.blocked(), previous.previous());
        } catch (RuntimeException failure) {
            correlator.onSampleFailure();
            sampleErrors.increment();
            last = Sample.unavailable(started);
        }
    }

    private static RawSample toRawSample(AdmissionMapper.BacklogSample raw) {
        if (raw.oldestOrderId() == null) {
            return RawSample.empty(raw.queryStartMillis(), raw.sampleEndMillis());
        }
        return RawSample.pending(raw.queryStartMillis(), raw.sampleEndMillis(), raw.oldestOrderId(),
                Objects.requireNonNull(raw.oldestAcceptedMillis()),
                raw.queryStartAgeMillis() == null ? 0L : raw.queryStartAgeMillis(),
                Objects.requireNonNull(raw.sampleEndAgeMillis()));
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

    private Set<Long> verifiedIsolation(long backwardAdjustmentMs) {
        if (backwardAdjustmentMs > 86_400_000L) {
            return Set.of();
        }
        long threshold = backwardAdjustmentMs > 0 ? maxAgeMs - backwardAdjustmentMs : maxAgeMs;
        var overdue = rows.overdue(threshold, ISOLATION_LIMIT + 1);
        if (overdue.size() > ISOLATION_LIMIT) {
            return Set.of();
        }
        var scopes = new HashSet<Long>();
        for (var row : overdue) {
            if (!row.isolated()) {
                return Set.of();
            }
            scopes.add(row.activityId());
        }
        return Set.copyOf(scopes);
    }

    public boolean draining() {
        return !accepting;
    }

    public void requireCapacity() {
        BizException rejection = capacityRejection(0);
        if (rejection != null) {
            recordRejection();
            throw rejection;
        }
    }

    BizException capacityRejection(long activity) {
        var sample = last;
        if (accepting && (!enforcing || healthy(sample, nanoClock.getAsLong()) && !sample.isolated(activity))) {
            return null;
        }
        return new AdmissionBackpressureException();
    }

    public void recordRejection() {
        rejections.increment();
    }

    boolean permits(long now) {
        return accepting && (!enforcing || healthy(now));
    }

    private boolean healthy(long now) {
        return healthy(last, now);
    }

    private boolean healthy(Sample sample, long now) {
        return sample.healthy() == 3 && now - sample.started() <= staleNanos;
    }
}
