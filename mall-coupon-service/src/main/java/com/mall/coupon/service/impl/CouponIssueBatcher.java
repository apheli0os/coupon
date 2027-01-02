package com.mall.coupon.service.impl;

import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.trace.TraceIdSupport;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Component
public final class CouponIssueBatcher {
    private final CouponIssueLedger ledger;
    private final CouponIssueMetrics metrics;
    private final int batchSize;
    private final int maxInflight;
    private final int wakeSize;
    private final long queueTimeoutNanos;
    private final Map<LaneKey, ArrayDeque<Ticket>> lanes = new HashMap<>();
    private CouponAdmissionWorkers workers;
    private CouponAdmissionReadAhead readAhead;
    private DirectCouponWallet directWallet;
    private RedisCouponWallet redisWallet;
    private volatile int bucketCount = 1;
    private volatile int redisAdmissionLanes = 1;
    private Counter secondaryLaneEnqueued;
    private volatile long lingerNanos;
    private volatile boolean collectFirst;
    private int inflight;
    private int peakInflight;

    private record LaneKey(long template, int bucket, int admissionLane) { }

    public CouponIssueBatcher(CouponIssueLedger ledger, CouponIssueMetrics metrics,
                              int batchSize, int maxInflight, long queueTimeoutMillis) {
        this(ledger, metrics, batchSize, maxInflight, queueTimeoutMillis, 8);
    }

    @Autowired
    public CouponIssueBatcher(CouponIssueLedger ledger, CouponIssueMetrics metrics,
                              @Value("${mall.coupon.issue.batch-size:32}") int batchSize,
                              @Value("${mall.coupon.issue.max-inflight:128}") int maxInflight,
                              @Value("${mall.coupon.issue.queue-timeout-ms:2000}") long queueTimeoutMillis,
                              @Value("${mall.coupon.issue.batch-wake-size:8}") int batchWakeSize) {
        if (batchSize < 1 || maxInflight < 1 || queueTimeoutMillis < 1) {
            throw new IllegalArgumentException("Coupon admission limits must be positive");
        }
        this.ledger = ledger;
        this.metrics = metrics;
        this.batchSize = batchSize;
        this.maxInflight = maxInflight;
        if (batchWakeSize < 2) {
            throw new IllegalArgumentException("Expected at least two requests for early wake");
        }
        this.wakeSize = Math.min(batchWakeSize, Math.min(batchSize, maxInflight));
        this.queueTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(queueTimeoutMillis);
    }

    @Autowired(required = false)
    void configureDirectWallet(DirectCouponWallet wallet, DataSource source, Environment environment) {
        DirectWalletTrial.requireIsolated(source, environment);
        directWallet = wallet;
    }

    DirectCouponWallet directWallet() {
        return directWallet;
    }

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet, DataSource source, Environment environment,
                              StringRedisTemplate redis, RedissonClient redisson, MeterRegistry registry) {
        wallet.pinSeedEpoch(RedisWalletTrial.requireIsolated(source, environment, redis, redisson, batchSize));
        redisWallet = wallet;
        configureRedisAdmissionLanes(
                environment.getProperty("mall.coupon.redis-wallet.admission-lanes", Integer.class, 1), registry);
    }

    RedisCouponWallet redisWallet() {
        return redisWallet;
    }

    void configureRedisAdmissionLanes(int lanes, MeterRegistry registry) {
        if (lanes != 1 && lanes != 2) {
            throw new IllegalArgumentException("mall.coupon.redis-wallet.admission-lanes must be 1 or 2");
        }
        secondaryLaneEnqueued = registry.counter("mall.coupon.redis.wallet.admission.secondary");
        redisAdmissionLanes = lanes;
        registry.gauge("mall.coupon.redis.wallet.admission.lanes", this,
                batcher -> batcher.redisWallet != null && batcher.directWallet == null && batcher.bucketCount == 1
                        ? batcher.redisAdmissionLanes : 1);
    }

    private LaneKey routeLane(long template, long buyer, int buckets) {
        int bucket = buckets == 1 ? 0 : Math.floorMod(buyer, buckets);
        int admissionLane = buckets == 1 && directWallet == null && redisAdmissionLanes == 2
                && redisWallet != null && redisWallet.isHotActive(template)
                ? Math.floorMod(buyer, 2) : 0;
        return new LaneKey(template, bucket, admissionLane);
    }

    @Autowired(required = false)
    void configureWorkers(CouponAdmissionWorkers workers) {
        this.workers = workers;
    }

    @Autowired(required = false)
    synchronized void configureReadAhead(CouponAdmissionReadAhead reader) {
        this.readAhead = reader;
    }

    @Autowired
    void configureBucketCount(@Value("${mall.coupon.issue.bucket-count:1}") int bucketCount) {
        if (!CouponTemplateBuckets.isValidBucketCount(bucketCount)) {
            throw new IllegalArgumentException("mall.coupon.issue.bucket-count must be 1, 2, 4, 8, or 16");
        }
        this.bucketCount = bucketCount;
    }

    @Autowired
    void configureFirstRequest(@Value("${mall.coupon.issue.collect-first:false}") boolean enabled,
                               MeterRegistry registry) {
        collectFirst = enabled;
        registry.gauge("mall.coupon.issue.batch.collect.first", this, batcher -> batcher.collectFirst ? 1 : 0);
    }

    @Autowired
    void configureLinger(@Value("${mall.coupon.issue.batch-linger-ms:0}") long millis, MeterRegistry registry) {
        long nanos = TimeUnit.MILLISECONDS.toNanos(millis);
        if (millis < 0 || millis > 50 || nanos >= queueTimeoutNanos) {
            throw new IllegalArgumentException("Coupon batch linger must be 0..50 ms and below the queue timeout");
        }
        lingerNanos = nanos;
        registry.gauge("mall.coupon.issue.batch.limit", this, batcher -> batcher.batchSize);
        registry.gauge("mall.coupon.issue.batch.wake.size", this, batcher -> batcher.wakeSize);
        registry.gauge("mall.coupon.issue.admission.capacity", this, batcher -> batcher.maxInflight);
        registry.gauge("mall.coupon.issue.admission.active", this, CouponIssueBatcher::inflight);
        registry.gauge("mall.coupon.issue.admission.peak", this, CouponIssueBatcher::peakInflight);
        registry.gauge("mall.coupon.issue.batch.linger.ms", this,
                batcher -> TimeUnit.NANOSECONDS.toMillis(batcher.lingerNanos));
    }

    Acceptance accept(long template, long buyer, String key, Supplier<CouponClaimThrottledException> throttled) {
        if (workers != null) {
            try {
                return submit(template, buyer, key, throttled).toCompletableFuture().join();
            } catch (CompletionException failure) {
                if (failure.getCause() instanceof RuntimeException error) {
                    throw error;
                }
                if (failure.getCause() instanceof Error error) {
                    throw error;
                }
                throw failure;
            }
        }
        int buckets = bucketCount;
        var laneKey = routeLane(template, buyer, buckets);
        var ticket = new Ticket(new Request(buyer, key, TraceIdSupport.currentOrNew()), null);
        if (enqueue(laneKey, ticket) == Position.REJECTED) {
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
                process(laneKey, buckets > 1, take(laneKey), throttled);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        return ticket.result(template);
    }

    boolean asynchronous() {
        return workers != null;
    }

    CompletionStage<Acceptance> submit(long template, long buyer, String key, Supplier<CouponClaimThrottledException> throttled) {
        if (workers == null) {
            throw new IllegalStateException("Asynchronous coupon admission is disabled");
        }
        var laneKey = routeLane(template, buyer, bucketCount);
        var promise = new CompletableFuture<Acceptance>();
        var ticket = new Ticket(new Request(buyer, key, TraceIdSupport.currentOrNew()), promise);
        var position = enqueue(laneKey, ticket);
        if (position == Position.REJECTED) {
            metrics.record("admission_overflow", 1);
            throw throttled.get();
        }
        try {
            long remaining = queueTimeoutNanos - (System.nanoTime() - ticket.started);
            var timer = workers.expire(() -> withdrawAsync(laneKey, ticket, throttled, "admission_timeout"), remaining);
            promise.whenComplete((value, error) -> timer.cancel(false));
        } catch (RuntimeException unavailable) {
            withdrawAsync(laneKey, ticket, throttled, "admission_overflow");
        } finally {
            if (position == Position.FIRST) {
                dispatch(laneKey, throttled);
            }
        }
        return promise.minimalCompletionStage();
    }

    private void withdrawAsync(LaneKey laneKey, Ticket ticket, Supplier<CouponClaimThrottledException> throttled,
                               String reason) {
        if (withdraw(laneKey, ticket)) {
            try {
                metrics.duration("admission_queue", ticket.started);
                metrics.record(reason, 1);
                ticket.promise.completeExceptionally(throttled.get());
            } catch (RuntimeException | Error error) {
                ticket.promise.completeExceptionally(error);
            }
        }
    }

    private void dispatch(LaneKey key, Supplier<CouponClaimThrottledException> throttled) {
        try {
            workers.execute(() -> runBatch(key, throttled));
        } catch (RejectedExecutionException closed) {
            List<Ticket> remaining;
            synchronized (this) {
                remaining = List.copyOf(lanes.remove(key));
                inflight -= remaining.size();
            }
            for (var ticket : remaining) {
                try {
                    metrics.record("admission_overflow", 1);
                    ticket.promise.completeExceptionally(throttled.get());
                } catch (RuntimeException | Error failure) {
                    ticket.promise.completeExceptionally(failure);
                }
            }
        }
    }

    private void runBatch(LaneKey key, Supplier<CouponClaimThrottledException> throttled) {
        Ticket leader;
        synchronized (this) {
            var lane = lanes.get(key);
            if (lane.isEmpty()) {
                lanes.remove(key);
                return;
            }
            leader = lane.getFirst();
            leader.leader = true;
        }
        boolean interrupted = false;
        try {
            if (lingerNanos > 0) {
                interrupted = collect(key, leader);
            }
        } finally {
            process(key, bucketCount > 1, take(key), throttled);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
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

    private enum Position { FIRST, FOLLOWER, REJECTED }

    private Position enqueue(LaneKey laneKey, Ticket ticket) {
        Position position;
        CouponAdmissionReadAhead.Pending pending = null;
        synchronized (this) {
            position = enqueueLocked(laneKey, ticket);
            if (position == Position.FOLLOWER) {
                pending = planNext(laneKey, lanes.get(laneKey));
            }
        }
        if (position != Position.REJECTED && laneKey.admissionLane() == 1) {
            secondaryLaneEnqueued.increment();
        }
        if (pending != null) {
            pending.submit();
        }
        return position;
    }

    private Position enqueueLocked(LaneKey laneKey, Ticket ticket) {
        if (inflight >= maxInflight) {
            return Position.REJECTED;
        }
        var lane = lanes.get(laneKey);
        boolean first = lane == null;
        if (first) {
            lane = new ArrayDeque<>();
            lanes.put(laneKey, lane);
            if (ticket.promise == null) {
                ticket.promote();
            }
        }
        lane.addLast(ticket);
        if (lane.size() == wakeSize && lane.getFirst().filled != null) {
            lane.getFirst().filled.countDown();
        }
        inflight++;
        peakInflight = Math.max(peakInflight, inflight);
        return first ? Position.FIRST : Position.FOLLOWER;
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
        int minimumToCollect = collectFirst && (bucketCount > 1 || directWallet != null || redisWallet != null)
                && leader.promise == null ? 1 : 2;
        if (size < minimumToCollect || size >= wakeSize || inflight >= maxInflight || remainingBudget(leader.started) <= 0) {
            return null;
        }
        leader.filled = new CountDownLatch(1);
        return leader.filled;
    }

    private CouponAdmissionReadAhead.Pending planNext(LaneKey laneKey, ArrayDeque<Ticket> lane) {
        if (directWallet != null || redisWallet != null || readAhead == null || bucketCount != 1
                || workers != null || batchSize < 2 || lane.size() < batchSize) {
            return null;
        }
        var head = lane.getFirst();
        if (head.leader || head.ahead != null) {
            return null;
        }
        head.ahead = readAhead.plan(laneKey.template(), lane.stream().limit(batchSize).map(t -> t.request).toList());
        return head.ahead;
    }

    private List<Ticket> take(LaneKey laneKey) {
        List<Ticket> batch;
        CouponAdmissionReadAhead.Pending pending;
        synchronized (this) {
            var lane = lanes.get(laneKey);
            int size = Math.min(batchSize, lane.size());
            batch = new ArrayList<>(size);
            for (int index = 0; index < size; index++) {
                batch.add(lane.removeFirst());
            }
            pending = planNext(laneKey, lane);
        }
        if (pending != null) {
            pending.submit();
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

    private void process(LaneKey laneKey, boolean striped, List<Ticket> batch,
                         Supplier<CouponClaimThrottledException> throttled) {
        try {
            for (var ticket : batch) {
                metrics.duration("admission_queue", ticket.started);
            }
            metrics.admissionBatch(batch.size());
            var selected = redisWallet == null ? null : redisWallet.forClaim(laneKey.template());
            if (selected != null) {
                apply(batch, redisWallet.accept(selected, batch.stream().map(ticket -> ticket.request).toList()));
            } else if (directWallet == null && batch.size() == 1) {
                var ticket = batch.get(0);
                Acceptance decision = striped || ticket.promise != null
                        ? ledger.acceptBucket(laneKey.template(), laneKey.bucket(), ticket.request)
                        : ledger.accept(laneKey.template(), ticket.request.buyer(), ticket.request.key());
                ticket.outcome = new Outcome(decision, null);
            } else {
                var requests = batch.stream().map(ticket -> ticket.request).toList();
                var ahead = batch.get(0).ahead;
                var outcomes = resolve(laneKey, striped, requests, ahead);
                apply(batch, outcomes);
            }
        } catch (RuntimeException | Error failure) {
            for (var ticket : batch) {
                ticket.failure = failure;
            }
        } finally {
            if (handoff(laneKey, batch.size())) {
                dispatch(laneKey, throttled);
            }
            for (var ticket : batch) {
                ticket.finish(laneKey.template());
            }
        }
    }

    private static void apply(List<Ticket> batch, List<Outcome> outcomes) {
        if (outcomes.size() != batch.size()) {
            throw new IllegalStateException("Incomplete admission outcomes");
        }
        for (int index = 0; index < batch.size(); index++) {
            batch.get(index).outcome = outcomes.get(index);
        }
    }

    private List<Outcome> resolve(LaneKey lane, boolean striped, List<Request> requests,
                                  CouponAdmissionReadAhead.Pending ahead) {
        if (directWallet != null) {
            return directWallet.accept(lane.template(), requests);
        }
        if (striped) {
            return List.copyOf(ledger.acceptBucketBatch(lane.template(), lane.bucket(), requests));
        }
        return List.copyOf(ahead == null ? ledger.acceptBatch(lane.template(), requests)
                : ledger.acceptBatch(lane.template(), requests, ahead));
    }

    private synchronized boolean handoff(LaneKey laneKey, int size) {
        inflight -= size;
        var lane = lanes.get(laneKey);
        if (lane.isEmpty()) {
            lanes.remove(laneKey);
        } else if (workers != null) {
            return true;
        } else {
            lane.getFirst().promote();
        }
        return false;
    }

    private static final class Ticket {
        private final Request request;
        private final long started = System.nanoTime();
        private final Semaphore ready;
        private final CompletableFuture<Acceptance> promise;
        private CountDownLatch filled;
        private CouponAdmissionReadAhead.Pending ahead;
        private boolean leader;
        private Outcome outcome;
        private Throwable failure;

        private Ticket(Request request, CompletableFuture<Acceptance> promise) {
            this.request = request;
            this.promise = promise;
            this.ready = promise == null ? new Semaphore(0) : null;
        }

        private void finish(long template) {
            if (promise != null) {
                try {
                    promise.complete(result(template));
                } catch (RuntimeException | Error error) {
                    promise.completeExceptionally(error);
                }
            } else if (!leader) {
                ready.release();
            }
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
