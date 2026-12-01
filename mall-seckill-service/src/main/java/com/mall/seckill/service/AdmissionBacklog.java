package com.mall.seckill.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Set;

@Slf4j
@Component
public class AdmissionBacklog {
    private final AdmissionMapper rows;
    private final long maxAgeMs;
    private final long staleNanos;
    private final boolean accepting;
    private final boolean enforcing;
    private final Counter rejections;
    private final Counter sampleErrors;
    private static final long FAILURE_LOG_INTERVAL = Duration.ofMinutes(1).toNanos();
    private Long failureSince;
    private long lastFailureLog;
    private volatile Sample last = new Sample(-1, 0, 0);

    private record Sample(long age, long started, int healthy) { }

    public AdmissionBacklog(AdmissionMapper rows, MeterRegistry metrics,
            @Value("${mall.seckill.admission.max-age:750ms}") Duration maxAge,
            @Value("${mall.seckill.admission.stale-after:750ms}") Duration staleAfter,
            @Value("${mall.seckill.admission-accepting:true}") boolean accepting, Environment environment) {
        this.rows = rows;
        this.maxAgeMs = maxAge.toMillis();
        this.staleNanos = staleAfter.toNanos();
        this.accepting = accepting;
        enforcing = !Set.of(environment.getActiveProfiles()).equals(Set.of("dev", "bench-raw"));
        this.rejections = metrics.counter("mall.seckill.admission.backlog.rejected");
        this.sampleErrors = metrics.counter("mall.seckill.admission.backlog.sample.errors");
        Gauge.builder("mall.seckill.admission.oldest.pending.ms", this, backlog -> backlog.last.age()).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.admitting", this, backlog -> backlog.permits(System.nanoTime()) ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.enforcing", this, backlog -> backlog.enforcing ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.admission.backlog.healthy", this, backlog -> backlog.healthy(System.nanoTime()) ? 1 : 0).register(metrics);
    }

    @Scheduled(fixedDelayString = "${mall.seckill.admission.poll-ms:250}")
    public void sample() {
        sample(System.nanoTime());
    }

    void sample(long started) {
        try {
            long age = rows.oldestPendingMillis();
            if (failureSince != null) {
                log.info("Admission backlog sampling recovered after {} ms", (started - failureSince) / 1_000_000);
                failureSince = null;
            }
            Sample previous = last;
            int streak = started - previous.started() <= staleNanos ? previous.healthy() : 0;
            int nextHealthy = age >= 0 && age <= maxAgeMs ? Math.min(3, streak + 1) : 0;
            if (previous.healthy() == 3 && nextHealthy < 3) {
                log.warn("Admission backlog paused ageMs={} elapsedMs={} queryMs={} nextHealthy={}",
                        age, (started - previous.started()) / 1_000_000, (System.nanoTime() - started) / 1_000_000, nextHealthy);
            }
            last = new Sample(age, started, nextHealthy);
        } catch (RuntimeException failure) {
            sampleErrors.increment();
            last = new Sample(-1, started, 0);
            if (failureSince == null || started - lastFailureLog >= FAILURE_LOG_INTERVAL) {
                if (failureSince == null) {
                    failureSince = started;
                }
                lastFailureLog = started;
                log.warn("Admission backlog sampling unavailable for {} ms", (started - failureSince) / 1_000_000, failure);
            }
        }
    }

    public void requireCapacity() {
        if (closed()) {
            throw rejection();
        }
    }

    boolean closed() {
        return !permits(System.nanoTime());
    }

    BizException rejection() {
        rejections.increment();
        return new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "建单积压或采样过期，请保留请求标识稍后重试");
    }

    boolean permits(long now) {
        return accepting && (!enforcing || healthy(now));
    }

    boolean enforcesLimits() {
        return enforcing;
    }

    private boolean healthy(long now) {
        Sample sample = last;
        return sample.healthy() == 3 && now - sample.started() <= staleNanos;
    }
}
