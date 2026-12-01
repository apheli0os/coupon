package com.mall.seckill.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

@Component
public final class ActivityAdmissionGate {
    private final ConcurrentHashMap<Long, Activity> activities = new ConcurrentHashMap<>();
    private final LongAdder waiting = new LongAdder();
    private final int activeLimit;
    private final int outstandingLimit;
    private final long waitNanos;
    private final boolean enabled;
    private final Timer acquiredWait;
    private final Timer timeoutWait;
    private final Timer interruptedWait;
    private final Counter full;
    private final Counter timedOut;
    private final Counter interrupted;

    public ActivityAdmissionGate(@Value("${mall.seckill.admission.activity.active:2}") int active,
            @Value("${mall.seckill.admission.activity.waiting:10}") int waiting,
            @Value("${mall.seckill.admission.activity.max-wait:60ms}") Duration maxWait,
            AdmissionBacklog backlog, MeterRegistry metrics) {
        if (active < 1 || waiting < 0 || maxWait.isNegative()) {
            throw new IllegalArgumentException("Invalid activity admission limits");
        }
        activeLimit = active;
        outstandingLimit = Math.addExact(active, waiting);
        waitNanos = maxWait.toNanos();
        enabled = backlog.enforcesLimits();
        Gauge.builder("mall.seckill.admission.activity.enabled", this, gate -> gate.enabled ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.admission.activity.tracked", activities, map -> map.size()).register(metrics);
        Gauge.builder("mall.seckill.admission.activity.waiting", this.waiting, LongAdder::sum).register(metrics);
        acquiredWait = waitTimer(metrics, "acquired");
        timeoutWait = waitTimer(metrics, "timeout");
        interruptedWait = waitTimer(metrics, "interrupted");
        full = metrics.counter("mall.seckill.admission.activity.rejected", "reason", "full");
        timedOut = metrics.counter("mall.seckill.admission.activity.rejected", "reason", "timeout");
        interrupted = metrics.counter("mall.seckill.admission.activity.rejected", "reason", "interrupted");
    }

    private static Timer waitTimer(MeterRegistry metrics, String outcome) {
        return Timer.builder("mall.seckill.admission.activity.wait").tag("outcome", outcome)
                .serviceLevelObjectives(Duration.ofMillis(1), Duration.ofMillis(5), Duration.ofMillis(10),
                        Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(60), Duration.ofMillis(100),
                        Duration.ofMillis(250), Duration.ofMillis(500)).register(metrics);
    }

    <T> T execute(long id, Supplier<T> transaction) {
        if (!enabled) {
            return transaction.get();
        }
        long started = System.nanoTime();
        Activity activity = activities.compute(id, (ignored, existing) -> {
            Activity entry = existing == null ? new Activity(activeLimit) : existing;
            if (entry.outstanding >= outstandingLimit) {
                throw reject(full);
            }
            entry.outstanding++;
            return entry;
        });
        try {
            acquire(activity, started);
            try {
                return transaction.get();
            } finally {
                activity.slots.release();
            }
        } finally {
            activities.computeIfPresent(id, (ignored, entry) -> --entry.outstanding == 0 ? null : entry);
        }
    }

    private void acquire(Activity activity, long started) {
        waiting.increment();
        Timer outcome = acquiredWait;
        try {
            long remaining = Math.max(0, waitNanos - (System.nanoTime() - started));
            if (!activity.slots.tryAcquire(remaining, TimeUnit.NANOSECONDS)) {
                outcome = timeoutWait;
                throw reject(timedOut);
            }
        } catch (InterruptedException e) {
            outcome = interruptedWait;
            Thread.currentThread().interrupt();
            throw reject(interrupted);
        } finally {
            waiting.decrement();
            outcome.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    private static BizException reject(Counter rejected) {
        rejected.increment();
        return new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "活动购买繁忙，请使用相同的请求标识重试");
    }

    private static final class Activity {
        private final Semaphore slots;
        private int outstanding;

        private Activity(int activeLimit) {
            slots = new Semaphore(activeLimit, true);
        }
    }
}
