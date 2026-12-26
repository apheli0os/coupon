package com.mall.coupon.service.impl;

import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.trace.TraceIdSupport;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public final class CouponIssueBatcher {
    private final CouponIssueLedger ledger;
    private final CouponIssueMetrics metrics;
    private final int batchSize;
    private static final int EARLY_WAKE_SIZE = 8;
    private final int maxInflight;
    private final int wakeSize;
    private final long queueTimeoutNanos;
    private final Map<LaneKey, ArrayDeque<Ticket>> lanes = new HashMap<>();
    private volatile int bucketCount = 1;
    private volatile long lingerNanos;
    private int inflight;
    private int peakInflight;

    private record LaneKey(long template, int bucket) { }

    @Autowired
    public CouponIssueBatcher(CouponIssueLedger ledger, CouponIssueMetrics metrics,
                              @Value("${mall.coupon.issue.batch-size:32}") int batchSize,
                              @Value("${mall.coupon.issue.max-inflight:128}") int maxInflight,
                              @Value("${mall.coupon.issue.queue-timeout-ms:2000}") long queueTimeoutMillis) {
        if (batchSize < 1 || maxInflight < 1 || queueTimeoutMillis < 1) {
            throw new IllegalArgumentException("Coupon admission limits must be positive");
        }
        this.ledger = ledger;
        this.metrics = metrics;
        this.batchSize = batchSize;
        this.maxInflight = maxInflight;
        this.wakeSize = Math.min(EARLY_WAKE_SIZE, Math.min(batchSize, maxInflight));
        this.queueTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(queueTimeoutMillis);
    }

    @Autowired
    void configureBucketCount(@Value("${mall.coupon.issue.bucket-count:1}") int bucketCount) {
        if (!CouponTemplateBuckets.isValidBucketCount(bucketCount)) {
            throw new IllegalArgumentException("mall.coupon.issue.bucket-count must be 1, 2, 4, 8, or 16");
        }
        this.bucketCount = bucketCount;
    }

    @Autowired
    void configureLinger(@Value("${mall.coupon.issue.batch-linger-ms:0}") long millis, MeterRegistry registry) {
        long nanos = TimeUnit.MILLISECONDS.toNanos(millis);
        if (millis < 0 || millis > 50 || nanos >= queueTimeoutNanos) {
            throw new IllegalArgumentException("Coupon batch linger must be 0..50 ms and below the queue timeout");
        }
        lingerNanos = nanos;
        registry.gauge("mall.coupon.issue.admission.capacity", this, batcher -> batcher.maxInflight);
        registry.gauge("mall.coupon.issue.admission.active", this, CouponIssueBatcher::inflight);
        registry.gauge("mall.coupon.issue.admission.peak", this, CouponIssueBatcher::peakInflight);
        registry.gauge("mall.coupon.issue.batch.linger.ms", this,
                batcher -> TimeUnit.NANOSECONDS.toMillis(batcher.lingerNanos));
    }

    Acceptance accept(long template, long buyer, String key, Supplier<CouponClaimThrottledException> throttled) {
        int buckets = bucketCount;
        int bucket = buckets == 1 ? 0 : Math.floorMod(buyer, buckets);
        var laneKey = new LaneKey(template, bucket);
        var ticket = new Ticket(new Request(buyer, key, TraceIdSupport.currentOrNew()));
        if (!enqueue(laneKey, ticket)) {
            metrics.record("admission_overflow", 1);
            throw throttled.get();
        }
        if (!ticket.awaitTurn(queueTimeoutNanos)) {
            if (withdraw(laneKey, ticket)) {
                metrics.duration("admission_queue", ticket.started);
                metrics.record("admission_timeout", 1);
                throw throttled.get();
            }
            ticket.ready.acquireUninterruptibly();
        }
        if (ticket.leader) {
            boolean interrupted = Thread.interrupted();
            try {
                if (!interrupted && lingerNanos > 0) {
                    interrupted = collect(laneKey, ticket);
                }
                process(laneKey, buckets > 1, take(laneKey));
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        return ticket.result(template);
    }

    synchronized int inflight() {
        return inflight;
    }

    private synchronized int peakInflight() {
        return peakInflight;
    }

    synchronized int activeLaneCount() {
        return lanes.size();
    }

    private synchronized boolean enqueue(LaneKey laneKey, Ticket ticket) {
        if (inflight >= maxInflight) {
            return false;
        }
        var lane = lanes.get(laneKey);
        if (lane == null) {
            lane = new ArrayDeque<>();
            lanes.put(laneKey, lane);
            ticket.promote();
        }
        lane.addLast(ticket);
        if (lane.size() == wakeSize && lane.getFirst().filled != null) {
            lane.getFirst().filled.countDown();
        }
        inflight++;
        peakInflight = Math.max(peakInflight, inflight);
        return true;
    }

    private boolean collect(LaneKey key, Ticket leader) {
        CountDownLatch filled = subscribe(key, leader);
        if (filled == null) {
            return false;
        }
        long start = System.nanoTime();
        try {
            boolean reached = awaitFill(filled, leader.started);
            metrics.observeBatchWait(reached ? "linger_target" : "linger_deadline", start);
            return false;
        } catch (InterruptedException signal) {
            metrics.observeBatchWait("linger_interrupted", start);
            return true;
        }
    }

    boolean awaitFill(CountDownLatch filled, long enqueued) throws InterruptedException {
        long remaining = remainingBudget(enqueued);
        return remaining > 0 && filled.await(remaining, TimeUnit.NANOSECONDS);
    }

    long remainingBudget(long enqueued) {
        return lingerNanos - (System.nanoTime() - enqueued);
    }

    private synchronized CountDownLatch subscribe(LaneKey key, Ticket leader) {
        int size = lanes.get(key).size();
        if (size < 2 || size >= wakeSize || inflight >= maxInflight || remainingBudget(leader.started) <= 0) {
            return null;
        }
        leader.filled = new CountDownLatch(1);
        return leader.filled;
    }

    private synchronized List<Ticket> take(LaneKey laneKey) {
        var lane = lanes.get(laneKey);
        int size = Math.min(batchSize, lane.size());
        var batch = new ArrayList<Ticket>(size);
        for (int index = 0; index < size; index++) {
            batch.add(lane.removeFirst());
        }
        return batch;
    }

    private synchronized boolean withdraw(LaneKey laneKey, Ticket ticket) {
        var lane = lanes.get(laneKey);
        if (ticket.leader || lane == null || !lane.remove(ticket)) {
            return false;
        }
        inflight--;
        return true;
    }

    private void process(LaneKey laneKey, boolean striped, List<Ticket> batch) {
        try {
            for (var ticket : batch) {
                metrics.duration("admission_queue", ticket.started);
            }
            metrics.admissionBatch(batch.size());
            if (batch.size() == 1) {
                var ticket = batch.get(0);
                Acceptance decision = striped
                        ? ledger.acceptBucket(laneKey.template(), laneKey.bucket(), ticket.request)
                        : ledger.accept(laneKey.template(), ticket.request.buyer(), ticket.request.key());
                ticket.outcome = new Outcome(decision, null);
            } else {
                var requests = batch.stream().map(ticket -> ticket.request).toList();
                var outcomes = List.copyOf(striped
                        ? ledger.acceptBucketBatch(laneKey.template(), laneKey.bucket(), requests)
                        : ledger.acceptBatch(laneKey.template(), requests));
                if (outcomes.size() != batch.size()) {
                    throw new IllegalStateException("Incomplete admission outcomes");
                }
                for (int index = 0; index < batch.size(); index++) {
                    batch.get(index).outcome = outcomes.get(index);
                }
            }
        } catch (RuntimeException | Error failure) {
            for (var ticket : batch) {
                ticket.failure = failure;
            }
        } finally {
            handoff(laneKey, batch.size());
            for (int index = 1; index < batch.size(); index++) {
                batch.get(index).ready.release();
            }
        }
    }

    private synchronized void handoff(LaneKey laneKey, int size) {
        inflight -= size;
        var lane = lanes.get(laneKey);
        if (lane.isEmpty()) {
            lanes.remove(laneKey);
        } else {
            lane.getFirst().promote();
        }
    }

    private static final class Ticket {
        private final Request request;
        private final long started = System.nanoTime();
        private final Semaphore ready = new Semaphore(0);
        private CountDownLatch filled;
        private boolean leader;
        private Outcome outcome;
        private Throwable failure;

        private Ticket(Request request) {
            this.request = request;
        }

        private void promote() {
            leader = true;
            ready.release();
        }

        private boolean awaitTurn(long timeout) {
            boolean interrupted = Thread.interrupted();
            try {
                while (true) {
                    try {
                        long remaining = timeout - (System.nanoTime() - started);
                        return ready.tryAcquire(remaining, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException signal) {
                        interrupted = true;
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private Acceptance result(long template) {
            if (failure instanceof RuntimeException exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            var decision = outcome.result();
            var row = decision.issue();
            if (row.templateId() != template || row.userId() != request.buyer() || !request.key().equals(row.requestKey())) {
                throw new DataIntegrityViolationException("Coupon admission returned another request's receipt");
            }
            return decision;
        }
    }
}
