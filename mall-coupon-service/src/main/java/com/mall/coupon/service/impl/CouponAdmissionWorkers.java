package com.mall.coupon.service.impl;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.async-admission", havingValue = "true")
final class CouponAdmissionWorkers implements AutoCloseable {
    private final ThreadPoolExecutor pool;
    private final Counter submitted;
    private final ScheduledThreadPoolExecutor timers;

    CouponAdmissionWorkers(@Value("${mall.coupon.issue.admission-workers:4}") int count,
                           @Value("${mall.coupon.issue.max-inflight:128}") int capacity, MeterRegistry registry) {
        if (count < 1 || count > 64 || capacity < 1) {
            throw new IllegalArgumentException("Invalid coupon admission worker settings");
        }
        var index = new AtomicInteger();
        pool = new ThreadPoolExecutor(count, count, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(capacity),
                task -> new Thread(task, "coupon-admission-" + index.incrementAndGet()));
        timers = new ScheduledThreadPoolExecutor(1, task -> new Thread(task, "coupon-admission-deadline"));
        timers.setRemoveOnCancelPolicy(true);
        submitted = registry.counter("mall.coupon.issue.admission.submitted");
        registry.gauge("mall.coupon.issue.admission.workers", pool, ThreadPoolExecutor::getMaximumPoolSize);
        registry.gauge("mall.coupon.issue.admission.waiting.lanes", pool, executor -> executor.getQueue().size());
    }

    void execute(Runnable task) {
        pool.execute(task);
    }

    ScheduledFuture<?> expire(Runnable action, long nanos) {
        var deadline = timers.schedule(action, nanos, TimeUnit.NANOSECONDS);
        submitted.increment();
        return deadline;
    }

    @Override
    @PreDestroy
    public void close() {
        pool.shutdown();
        timers.shutdown();
        try {
            pool.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
