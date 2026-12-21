package com.mall.coupon.service.impl;

import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.trace.TraceIdSupport;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public final class CouponIssueBatcher {
    private final CouponIssueLedger ledger;
    private final CouponIssueMetrics metrics;
    private final int batchSize;
    private final int maxInflight;
    private final long queueTimeoutNanos;
    private final Map<Long, ArrayDeque<Ticket>> lanes = new HashMap<>();
    private int inflight;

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
        this.queueTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(queueTimeoutMillis);
    }

    Acceptance accept(long template, long buyer, String key, Supplier<CouponClaimThrottledException> throttled) {
        var ticket = new Ticket(new Request(buyer, key, TraceIdSupport.currentOrNew()));
        if (!enqueue(template, ticket)) {
            metrics.record("admission_overflow", 1);
            throw throttled.get();
        }
        if (!ticket.awaitTurn(queueTimeoutNanos)) {
            if (withdraw(template, ticket)) {
                metrics.duration("admission_queue", ticket.started);
                metrics.record("admission_timeout", 1);
                throw throttled.get();
            }
            ticket.ready.acquireUninterruptibly();
        }
        if (ticket.leader) {
            boolean interrupted = Thread.interrupted();
            try {
                process(template, take(template));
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

    private synchronized boolean enqueue(long template, Ticket ticket) {
        if (inflight >= maxInflight) {
            return false;
        }
        var lane = lanes.get(template);
        if (lane == null) {
            lane = new ArrayDeque<>();
            lanes.put(template, lane);
            ticket.promote();
        }
        lane.addLast(ticket);
        inflight++;
        return true;
    }

    private synchronized List<Ticket> take(long template) {
        var lane = lanes.get(template);
        int size = Math.min(batchSize, lane.size());
        var batch = new ArrayList<Ticket>(size);
        for (int index = 0; index < size; index++) {
            batch.add(lane.removeFirst());
        }
        return batch;
    }

    private synchronized boolean withdraw(long template, Ticket ticket) {
        var lane = lanes.get(template);
        if (ticket.leader || lane == null || !lane.remove(ticket)) {
            return false;
        }
        inflight--;
        return true;
    }

    private void process(long template, List<Ticket> batch) {
        try {
            for (var ticket : batch) {
                metrics.duration("admission_queue", ticket.started);
            }
            metrics.admissionBatch(batch.size());
            if (batch.size() == 1) {
                var ticket = batch.get(0);
                ticket.outcome = new Outcome(ledger.accept(template, ticket.request.buyer(), ticket.request.key()), null);
            } else {
                var outcomes = List.copyOf(ledger.acceptBatch(template, batch.stream().map(ticket -> ticket.request).toList()));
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
            handoff(template, batch.size());
            for (int index = 1; index < batch.size(); index++) {
                batch.get(index).ready.release();
            }
        }
    }

    private synchronized void handoff(long template, int size) {
        inflight -= size;
        var lane = lanes.get(template);
        if (lane.isEmpty()) {
            lanes.remove(template);
        } else {
            lane.getFirst().promote();
        }
    }

    private static final class Ticket {
        private final Request request;
        private final long started = System.nanoTime();
        private final Semaphore ready = new Semaphore(0);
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
