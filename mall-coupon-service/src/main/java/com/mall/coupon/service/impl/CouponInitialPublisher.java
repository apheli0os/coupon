package com.mall.coupon.service.impl;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
@DependsOn("kafkaTemplate")
@ConditionalOnProperty(name = "mall.coupon.issue.async-first-send", havingValue = "true")
final class CouponInitialPublisher implements AutoCloseable {
    private final ThreadPoolExecutor worker;
    private final Counter queued;
    private final Counter inline;
    private final Counter abandoned;
    private final Timer delay;

    CouponInitialPublisher(@Value("${mall.coupon.issue.first-send-capacity:128}") int capacity, MeterRegistry registry) {
        if (capacity < 1 || capacity > 4096) {
            throw new IllegalArgumentException("Expected first send capacity in 1..4096");
        }
        var tasks = new ArrayBlockingQueue<Runnable>(capacity);
        worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, tasks,
                task -> new Thread(null, task, "coupon-initial-publisher", 0, false));
        queued = registry.counter("mall.coupon.issue.publisher.actions", "outcome", "queued");
        inline = registry.counter("mall.coupon.issue.publisher.actions", "outcome", "inline");
        abandoned = registry.counter("mall.coupon.issue.publisher.actions", "outcome", "abandoned");
        delay = registry.timer("mall.coupon.issue.publisher.delay");
        registry.gauge("mall.coupon.issue.publisher.capacity", this, publisher -> capacity);
        registry.gauge("mall.coupon.issue.publisher.depth", tasks, ArrayBlockingQueue::size);
    }

    void submit(Runnable send) {
        long start = System.nanoTime();
        try {
            worker.execute(() -> {
                observeDelay(start);
                send.run();
            });
        } catch (RejectedExecutionException fullOrClosing) {
            observe(inline, 1);
            send.run();
            return;
        }
        observe(queued, 1);
    }

    private void observeDelay(long start) {
        try {
            delay.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        } catch (RuntimeException unavailable) {
            return;
        }
    }

    private static void observe(Counter counter, int count) {
        try {
            counter.increment(count);
        } catch (RuntimeException unavailable) {
            return;
        }
    }

    @Override
    @PreDestroy
    public void close() {
        worker.shutdown();
        try {
            if (!worker.awaitTermination(3, TimeUnit.SECONDS)) {
                observe(abandoned, worker.shutdownNow().size());
            }
        } catch (InterruptedException interrupted) {
            observe(abandoned, worker.shutdownNow().size());
            Thread.currentThread().interrupt();
        }
    }
}
