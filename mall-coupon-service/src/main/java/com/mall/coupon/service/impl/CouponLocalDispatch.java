package com.mall.coupon.service.impl;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

@Component
@DependsOn("kafkaTemplate")
@ConditionalOnProperty(name = "mall.coupon.issue.local-dispatch.enabled", havingValue = "true")
@Slf4j
final class CouponLocalDispatch {
    static final String METER_PREFIX = "mall.coupon.issue.local.dispatch.";
    private final CouponIssueDelivery delivery;
    private final CouponIssueSnapshot snapshots;
    private final CouponTemplateBuckets buckets;
    private final CouponIssueMetrics metrics;
    private final ExecutorService workers;
    private final List<ArrayBlockingQueue<Pending>> queues;
    private final List<Counter> assigned;
    private final int batchSize;
    private final AtomicInteger active = new AtomicInteger();
    private final DistributionSummary batchWidths;
    private final Counter fullFallbacks;
    private final Counter stoppingFallbacks;
    private final Counter decodeFailures;
    private final Counter deliveryFailures;
    private final Counter shutdownFailures;
    private volatile boolean accepting;

    CouponLocalDispatch(CouponIssueDelivery delivery, CouponIssueSnapshot snapshots, CouponTemplateBuckets buckets,
                        CouponIssueMetrics metrics, MeterRegistry registry,
                        @Value("${mall.coupon.issue.local-dispatch.workers:4}") int workerCount,
                        @Value("${mall.coupon.issue.local-dispatch.capacity-per-worker:256}") int capacity,
                        @Value("${mall.coupon.issue.local-dispatch.batch-size:64}") int batchSize) {
        if (workerCount < 1 || workerCount > 32 || capacity < 1 || capacity > 4096
                || batchSize < 1 || batchSize > CouponIssueDelivery.PREFETCH_BATCH_LIMIT) {
            throw new IllegalArgumentException("Expected local dispatch workers 1..32, capacity per worker 1..4096 and batch size 1..256");
        }
        this.delivery = delivery;
        this.snapshots = snapshots;
        this.buckets = buckets;
        this.metrics = metrics;
        this.batchSize = batchSize;
        queues = new ArrayList<>(workerCount);
        assigned = new ArrayList<>(workerCount);
        for (int index = 0; index < workerCount; index++) {
            queues.add(new ArrayBlockingQueue<>(capacity));
            assigned.add(registry.counter(METER_PREFIX + "assigned", "worker", Integer.toString(index)));
        }
        var names = new AtomicInteger();
        workers = Executors.newFixedThreadPool(workerCount,
                task -> new Thread(null, task, "coupon-local-dispatch-" + names.incrementAndGet(), 0, false));
        batchWidths = registry.summary(METER_PREFIX + "batch");
        fullFallbacks = registry.counter(METER_PREFIX + "fallbacks", "reason", "full");
        stoppingFallbacks = registry.counter(METER_PREFIX + "fallbacks", "reason", "stopping");
        decodeFailures = registry.counter(METER_PREFIX + "failures", "stage", "decode");
        deliveryFailures = registry.counter(METER_PREFIX + "failures", "stage", "delivery");
        shutdownFailures = registry.counter(METER_PREFIX + "failures", "stage", "shutdown");
        registry.gauge(METER_PREFIX + "depth", this, CouponLocalDispatch::depth);
        registry.gauge(METER_PREFIX + "oldest.seconds", this, CouponLocalDispatch::oldestSeconds);
        registry.gauge(METER_PREFIX + "active", active);
    }

    @PostConstruct
    synchronized void start() {
        accepting = true;
        queues.forEach(queue -> workers.execute(() -> work(queue)));
    }

    boolean offer(Acceptance decision, Consumer<Acceptance> kafka) {
        Counter rejected;
        synchronized (this) {
            if (accepting) {
                int worker = workerIndex(decision.issue());
                if (queues.get(worker).offer(new Pending(decision, kafka, System.nanoTime()))) {
                    count(assigned.get(worker), 1);
                    return true;
                }
                rejected = fullFallbacks;
            } else {
                rejected = stoppingFallbacks;
            }
        }
        count(rejected, 1);
        return false;
    }

    int workerIndex(CouponIssue row) {
        int hash = Long.hashCode(row.templateId());
        int mixed = hash ^ hash >>> 22 ^ hash >>> 16;
        return Math.floorMod((long) mixed + buckets.bucketOf(row.userId()), queues.size());
    }

    private int depth() {
        return queues.stream().mapToInt(ArrayBlockingQueue::size).sum();
    }

    private double oldestSeconds() {
        long oldest = 0;
        for (var queue : queues) {
            var head = queue.peek();
            if (head != null) {
                oldest = Math.max(oldest, System.nanoTime() - head.enqueued());
            }
        }
        return oldest / 1_000_000_000.0;
    }

    private void work(ArrayBlockingQueue<Pending> queue) {
        try {
            while ((accepting || !queue.isEmpty()) && !Thread.currentThread().isInterrupted()) {
                var first = queue.poll(100, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                var batch = new ArrayList<Pending>(batchSize);
                batch.add(first);
                queue.drainTo(batch, batchSize - 1);
                active.addAndGet(batch.size());
                try {
                    if (accepting) {
                        deliver(batch);
                    } else {
                        batch.forEach(this::forward);
                    }
                } finally {
                    active.addAndGet(-batch.size());
                }
            }
        } catch (InterruptedException stopping) {
            Thread.currentThread().interrupt();
        }
    }

    private void deliver(List<Pending> batch) {
        var messages = new ArrayList<CouponClaimMessage>(batch.size());
        for (var pending : batch) {
            var decision = pending.acceptance();
            try {
                var message = decision.takeCreated();
                boolean prepared = message != null;
                messages.add(prepared ? message : snapshots.decode(decision.issue()));
                metrics.observeDispatchSource(prepared);
            } catch (RuntimeException failure) {
                count(decodeFailures, 1);
                log.warn("Local coupon snapshot deferred claimId={}", decision.issue().claimId(), failure);
            }
        }
        if (messages.isEmpty()) {
            return;
        }
        try {
            batchWidths.record(messages.size());
        } catch (RuntimeException unavailable) {
            log.debug("Local coupon batch width unavailable", unavailable);
        }
        try {
            delivery.consume(messages, true);
        } catch (RuntimeException failure) {
            count(deliveryFailures, messages.size());
            log.warn("Local coupon batch deferred size={}", messages.size(), failure);
        }
    }

    private void forward(Pending pending) {
        count(stoppingFallbacks, 1);
        try {
            pending.kafka().accept(pending.acceptance());
        } catch (RuntimeException failure) {
            count(shutdownFailures, 1);
            log.warn("Local coupon shutdown handoff deferred claimId={}", pending.acceptance().issue().claimId(), failure);
        }
    }

    @PreDestroy
    void close() {
        stopAccepting();
        workers.shutdown();
        try {
            if (!workers.awaitTermination(3, TimeUnit.SECONDS)) {
                deferPending();
            }
        } catch (InterruptedException stopping) {
            deferPending();
            Thread.currentThread().interrupt();
        }
    }

    synchronized void stopAccepting() {
        accepting = false;
    }

    private void deferPending() {
        workers.shutdownNow();
        int deferred = 0;
        for (var queue : queues) {
            while (queue.poll() != null) {
                deferred++;
            }
        }
        count(shutdownFailures, deferred);
    }

    private static void count(Counter counter, int amount) {
        try {
            counter.increment(amount);
        } catch (RuntimeException unavailable) {
            log.debug("Local coupon counter unavailable", unavailable);
        }
    }

    private record Pending(Acceptance acceptance, Consumer<Acceptance> kafka, long enqueued) {
    }
}
