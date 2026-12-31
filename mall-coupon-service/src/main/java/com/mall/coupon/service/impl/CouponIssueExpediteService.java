package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingRule;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.ExpediteState;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

@Slf4j
@Service
public final class CouponIssueExpediteService implements AutoCloseable {
    static final String OPERATIONS_METRIC = "mall.coupon.issue.expedite.operations";
    static final String REJECTIONS_METRIC = "mall.coupon.issue.expedite.rejections";
    static final String DURATION_METRIC = "mall.coupon.issue.expedite.duration";
    static final String SIGNAL_ENABLED_METRIC = "mall.coupon.issue.expedite.await.pending.signal.enabled";
    static final String RESERVE_METRIC = "mall.coupon.issue.expedite.reserve";

    private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final int ORDER_UNPAID = 0;
    private static final int MIN_RELEASE_BACKOFF_SECONDS = 2;
    private static final int MAX_RELEASE_BACKOFF_SECONDS = 5;
    private static final long WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);

    private final CouponIssueMapper issues;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueDelivery delivery;
    private final OrderFeignClient orderFeignClient;
    private final boolean enabled;
    private volatile boolean preferPendingOnFullQueue;
    private volatile boolean reserveBeforeValidation;
    private volatile CouponDeliverySignals pendingSignals;
    private RedisCouponWallet redisWallet;
    private final long timeoutNanos;
    private final long deliveryWaitNanos;
    private final Semaphore entryPermits;
    private final Semaphore receiptPermits;
    private final Semaphore reservationPermits;
    private final ThreadPoolExecutor pool;
    private final ConcurrentHashMap<EntryKey, EntryFlight> entryInFlight = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, InFlight> inFlight = new ConcurrentHashMap<>();
    private final Map<String, Counter> counters = new HashMap<>();
    private final Map<String, Counter> rejectionCounters = new HashMap<>();
    private final Timer requestDuration;
    private final Timer orderValidationDuration;
    private final Timer workerQueueDuration;
    private final Timer workerDuration;
    private final AtomicLong lastWarnNanos = new AtomicLong();

    @Autowired
    public CouponIssueExpediteService(
            CouponIssueMapper issues,
            CouponIssueSnapshot snapshots,
            CouponIssueDelivery delivery,
            OrderFeignClient orderFeignClient,
            MeterRegistry registry,
            @Value("${mall.coupon.issue.expedite.enabled:true}") boolean enabled,
            @Value("${mall.coupon.issue.expedite.max-concurrency:2}") int maxConcurrency,
            @Value("${mall.coupon.issue.expedite.queue-capacity:8}") int queueCapacity,
            @Value("${mall.coupon.issue.expedite.timeout-ms:1500}") long timeoutMillis,
            @Value("${mall.coupon.issue.expedite.entry-max-concurrency:8}") int entryMaxConcurrency,
            @Value("${mall.coupon.issue.expedite.delivery-wait-ms:120}") long deliveryWaitMillis) {
        if (maxConcurrency < 1 || queueCapacity < 1 || timeoutMillis < 1
                || deliveryWaitMillis < 1 || entryMaxConcurrency < 1) {
            throw new IllegalArgumentException("Coupon expedite limits must be positive");
        }
        this.issues = issues;
        this.snapshots = snapshots;
        this.delivery = delivery;
        this.orderFeignClient = orderFeignClient;
        this.enabled = enabled;
        this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        this.deliveryWaitNanos = TimeUnit.MILLISECONDS.toNanos(Math.min(timeoutMillis, deliveryWaitMillis));
        this.entryPermits = new Semaphore(entryMaxConcurrency, false);
        this.receiptPermits = new Semaphore(Math.min(maxConcurrency, entryMaxConcurrency), false);
        this.reservationPermits = new Semaphore(maxConcurrency);
        var sequence = new AtomicInteger();
        this.pool = new ThreadPoolExecutor(
                maxConcurrency,
                maxConcurrency,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                task -> {
                    var thread = new Thread(task, "coupon-issue-expedite-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
        for (var outcome : List.of("delivered", "already_delivered", "coalesced", "leased",
                "quarantined", "clock_deferred", "rejected", "timeout", "wait_deferred", "failed", "disabled",
                "receipt_hit", "receipt_fallback", "queue_pending",
                "reserve_attempt", "reserve_pending", "reserve_started", "reserve_released",
                "signal_wait", "signal_delivered", "signal_timeout", "signal_skipped")) {
            var counter = CouponIssueMetrics.expediteCounter(registry, outcome);
            if (counter != null) {
                counters.put(outcome, counter);
            }
        }
        for (var reason : List.of("entry_permit", "worker_queue")) {
            var counter = registerRejectionCounter(registry, reason);
            if (counter != null) {
                rejectionCounters.put(reason, counter);
            }
        }
        requestDuration = registerTimer(registry, "request");
        orderValidationDuration = registerTimer(registry, "order_validation");
        workerQueueDuration = registerTimer(registry, "worker_queue");
        workerDuration = registerTimer(registry, "worker");
        if (registry != null) {
            try {
                registry.gauge(SIGNAL_ENABLED_METRIC, this, service -> service.pendingSignals == null ? 0 : 1);
                registry.gauge(RESERVE_METRIC + ".enabled", this, service -> service.reserveBeforeValidation ? 1 : 0);
                registry.gauge(RESERVE_METRIC + ".capacity", pool, ThreadPoolExecutor::getMaximumPoolSize);
                registry.gauge(RESERVE_METRIC + ".held", this,
                        service -> service.pool.getMaximumPoolSize() - service.reservationPermits.availablePermits());
            } catch (RuntimeException failure) {
                warnThrottled("Coupon expedite metric failed outcome={} phase={} cause={}", "configuration", "gauge", failure);
            }
        }
    }

    public CouponIssueExpediteService(
            CouponIssueMapper issues,
            CouponIssueSnapshot snapshots,
            CouponIssueDelivery delivery,
            OrderFeignClient orderFeignClient,
            MeterRegistry registry,
            boolean enabled,
            int maxConcurrency,
            int queueCapacity,
            long timeoutMillis,
            int entryMaxConcurrency) {
        this(issues, snapshots, delivery, orderFeignClient, registry,
                enabled, maxConcurrency, queueCapacity, timeoutMillis, entryMaxConcurrency, timeoutMillis);
    }

    @Value("${mall.coupon.issue.expedite.prefer-pending-on-full-queue:false}")
    void setPreferPendingOnFullQueue(boolean prefer) {
        preferPendingOnFullQueue = prefer;
    }

    @Value("${mall.coupon.issue.expedite.reserve-before-validation:false}")
    void setReserveBeforeValidation(boolean reserve) {
        reserveBeforeValidation = enabled && reserve;
    }

    @Autowired(required = false)
    void bindPendingSignals(CouponDeliverySignals signals,
            @Value("${mall.coupon.issue.expedite.await-pending-signal:false}") boolean await) {
        pendingSignals = enabled && await ? signals : null;
    }

    @Autowired(required = false)
    void configureRedisWallet(RedisCouponWallet wallet) {
        redisWallet = wallet;
    }

    public CouponClaimReceipt expedite(Long templateId, String key, String orderId) {
        return expedite(templateId, key, orderId, false);
    }

    public CouponClaimReceipt expediteIfPending(Long templateId, String key, String orderId) {
        return expedite(templateId, key, orderId, true);
    }

    private CouponClaimReceipt expedite(Long templateId, String key, String orderId, boolean preferReceipt) {
        long started = System.nanoTime();
        try {
            return enter(templateId, key, orderId, preferReceipt, UserContext.getRequired(), started).receipt();
        } finally {
            recordDuration(requestDuration, started);
        }
    }

    public CompletableFuture<CouponClaimReceipt> expediteIfPendingAsync(Long templateId, String key, String orderId) {
        var signals = pendingSignals;
        if (signals == null) {
            return CompletableFuture.completedFuture(expediteIfPending(templateId, key, orderId));
        }
        long started = System.nanoTime();
        try {
            long buyer = UserContext.getRequired();
            var reply = enter(templateId, key, orderId, true, buyer, started);
            if (reply.signalEligible()) {
                var wait = awaitSignal(signals, templateId, buyer, reply.receipt(), started);
                if (wait.isPresent()) {
                    record("signal_wait");
                    var result = wait.get();
                    result.whenComplete((receipt, failure) -> {
                        record(receipt != null && receipt.state() == CouponClaimReceipt.State.DELIVERED
                                ? "signal_delivered" : "signal_timeout");
                        recordDuration(requestDuration, started);
                    });
                    return result;
                }
                record("signal_skipped");
            }
            recordDuration(requestDuration, started);
            return CompletableFuture.completedFuture(reply.receipt());
        } catch (RuntimeException | Error failure) {
            recordDuration(requestDuration, started);
            throw failure;
        }
    }

    private Optional<CompletableFuture<CouponClaimReceipt>> awaitSignal(CouponDeliverySignals signals, long templateId,
            long buyer, CouponClaimReceipt receipt, long started) {
        try {
            return signals.awaitPending(templateId, buyer, receipt, started, deliveryWaitNanos);
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite signal unavailable claimId={} templateId={} cause={}", receipt.claimId(), templateId, failure);
            return Optional.empty();
        }
    }

    private EntryResult enter(Long templateId, String key, String orderId, boolean preferReceipt, long buyer, long started) {
        String trimmedOrderId = validateInputs(templateId, key, orderId);
        if (redisWallet != null) {
            var selected = redisWallet.selected(templateId);
            if (selected != null) {
                if (!receiptPermits.tryAcquire()) {
                    recordRejection("entry_permit");
                    throw new CouponClaimThrottledException();
                }
                try {
                    var receipt = redisWallet.expedite(selected, buyer, key, enabled,
                            snapshot -> validateOrderEligibility(snapshot, loadValidatedOrder(trimmedOrderId, buyer)));
                    if (receipt == null) {
                        throw new BizException(ResultCode.NOT_FOUND, "未找到已获配的领券记录");
                    }
                    return direct(receipt);
                } finally {
                    receiptPermits.release();
                }
            }
        }
        if (!entryPermits.tryAcquire()) {
            if (preferReceipt && receiptPermits.tryAcquire()) {
                try {
                    record("receipt_fallback");
                    var receipt = readOwnReceipt(templateId, buyer, key);
                    if (receipt.state() == CouponClaimReceipt.State.DELIVERED) {
                        record("receipt_hit");
                        return direct(receipt);
                    }
                    return new EntryResult(receipt, true);
                } finally {
                    receiptPermits.release();
                }
            }
            recordRejection("entry_permit");
            throw new CouponClaimThrottledException();
        }
        try {
            if (!enabled) {
                record("disabled");
                return direct(readOwnReceipt(templateId, buyer, key));
            }
            var entryKey = new EntryKey(templateId, buyer, key, trimmedOrderId, preferReceipt);
            var existing = entryInFlight.get(entryKey);
            if (existing != null) {
                record("coalesced");
                return direct(awaitEntry(existing, started));
            }
            var created = new EntryFlight();
            var raced = entryInFlight.putIfAbsent(entryKey, created);
            if (raced != null) {
                record("coalesced");
                return direct(awaitEntry(raced, started));
            }
            return executeEntry(entryKey, created, started);
        } finally {
            entryPermits.release();
        }
    }

    int inFlightCount() {
        return inFlight.size();
    }

    int entryInFlightCount() {
        return entryInFlight.size();
    }

    int queuedCount() {
        return pool.getQueue().size();
    }

    static int releaseBackoffSeconds(int expectedAttempts) {
        return Math.min(MAX_RELEASE_BACKOFF_SECONDS, MIN_RELEASE_BACKOFF_SECONDS + Math.max(0, expectedAttempts));
    }

    private EntryResult executeEntry(EntryKey entryKey, EntryFlight entryFlight, long requestStartedNanos) {
        EntryResult result = null;
        Throwable failure = null;
        try {
            var template = entryKey.preferReceipt() ? null : requireTemplate(entryKey.templateId());
            ExpediteState state = issues.expediteState(entryKey.templateId(), entryKey.buyer(), entryKey.key());
            if (state == null) {
                throw new BizException(ResultCode.NOT_FOUND, "未找到已受理的领券记录");
            }
            if (state.claimId() <= 0) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "领券流水数据异常");
            }
            if (state.templateId() != entryKey.templateId()
                    || state.userId() != entryKey.buyer()
                    || !entryKey.key().equals(state.requestKey())) {
                throw new BizException(ResultCode.COUPON_NOT_OWNED);
            }
            if (entryKey.preferReceipt() && state.delivered()) {
                record("receipt_hit");
                result = direct(CouponClaimReceipt.of(state.claimId(), true));
                return result;
            }
            if (template == null) {
                template = requireTemplate(entryKey.templateId());
            }
            if (!Objects.equals(template.merchantId(), state.merchantId())) {
                throw new BizException(ResultCode.COUPON_MERCHANT_MISMATCH);
            }
            CouponIssue issue = state.issue();
            CouponClaimMessage snapshot = snapshots.decode(issue);
            validateSnapshot(snapshot, state, LocalDateTime.now());
            boolean mayDefer = entryKey.preferReceipt() && !state.quarantined() && !state.clockDeferred() && !state.recoveryLeased();
            if (preferPendingOnFullQueue && mayDefer
                    && pool.getQueue().remainingCapacity() == 0 && !inFlight.containsKey(state.claimId())) {
                record("queue_pending");
                result = new EntryResult(CouponClaimReceipt.of(state.claimId(), false), true);
                return result;
            }
            InFlight joining = null;
            if (reserveBeforeValidation && mayDefer) {
                joining = inFlight.get(state.claimId());
                if (joining == null) {
                    record("reserve_attempt");
                    if (!reservationPermits.tryAcquire()) {
                        record("reserve_pending");
                        result = new EntryResult(CouponClaimReceipt.of(state.claimId(), false), true);
                        return result;
                    }
                    entryFlight.reserved = true;
                }
            }
            OrderQueryResult order;
            long orderValidationStarted = System.nanoTime();
            try {
                order = loadValidatedOrder(entryKey.orderId(), entryKey.buyer());
                validateOrderEligibility(snapshot, order);
            } finally {
                recordDuration(orderValidationDuration, orderValidationStarted);
            }
            entryFlight.claimId = state.claimId();

            if (state.delivered()) {
                record("already_delivered");
                result = direct(CouponClaimReceipt.of(state.claimId(), true));
                return result;
            }
            if (state.quarantined()) {
                record("quarantined");
                result = direct(CouponClaimReceipt.of(state.claimId(), false));
                return result;
            }
            if (state.clockDeferred()) {
                record("clock_deferred");
                result = direct(CouponClaimReceipt.of(state.claimId(), false));
                return result;
            }
            result = dispatchOrCoalesce(state, issue, requestStartedNanos, entryFlight, joining);
            return result;
        } catch (RuntimeException | Error error) {
            failure = error;
            throw error;
        } finally {
            releaseEntryReservation(entryFlight);
            entryInFlight.remove(entryKey, entryFlight);
            if (failure != null) {
                entryFlight.future.completeExceptionally(failure);
            } else {
                entryFlight.future.complete(result);
            }
        }
    }

    private CouponIssueMapper.TemplateSummary requireTemplate(long templateId) {
        var template = issues.templateSummary(templateId);
        if (template == null || template.id() != templateId) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
        return template;
    }

    private CouponClaimReceipt readOwnReceipt(long templateId, long buyer, String key) {
        var status = issues.receiptStatus(templateId, buyer, key);
        if (status == null) {
            throw new BizException(ResultCode.NOT_FOUND, "未找到已受理的领券记录");
        }
        if (status.claimId() <= 0) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "领券流水数据异常");
        }
        return CouponClaimReceipt.of(status.claimId(), status.delivered());
    }

    private void releaseEntryReservation(EntryFlight entry) {
        if (entry.reserved) {
            entry.reserved = false;
            releaseReservation();
        }
    }

    private void releaseReservation() {
        reservationPermits.release();
        record("reserve_released");
    }

    private EntryResult dispatchOrCoalesce(ExpediteState state, CouponIssue issue, long requestStartedNanos,
                                           EntryFlight entryFlight, InFlight joining) {
        long claimId = state.claimId();
        var existing = joining != null ? joining : inFlight.get(claimId);
        if (existing != null) {
            releaseEntryReservation(entryFlight);
            record("coalesced");
            return direct(await(claimId, existing, requestStartedNanos));
        }
        if (state.recoveryLeased()) {
            record("leased");
            return direct(CouponClaimReceipt.of(claimId, false));
        }
        var created = new InFlight();
        var raced = inFlight.putIfAbsent(claimId, created);
        if (raced != null) {
            releaseEntryReservation(entryFlight);
            record("coalesced");
            return direct(await(claimId, raced, requestStartedNanos));
        }
        try {
            var mdc = MDC.getCopyOfContextMap();
            long enqueued = System.nanoTime();
            boolean reserved = entryFlight.reserved;
            pool.execute(() -> runWorker(state, issue, created, mdc, enqueued, reserved));
            entryFlight.reserved = false;
        } catch (RejectedExecutionException rejected) {
            completeAndRemove(claimId, created, false);
            recordRejection("worker_queue");
            return new EntryResult(CouponClaimReceipt.of(claimId, false), true);
        } catch (RuntimeException failure) {
            completeAndRemove(claimId, created, false);
            record("failed");
            warnThrottled("Coupon expedite submit failed claimId={} origin={} cause={}",
                    claimId, state.traceId(), failure);
            return direct(CouponClaimReceipt.of(claimId, false));
        } catch (Error error) {
            completeAndRemove(claimId, created, false);
            throw error;
        }
        return direct(await(claimId, created, requestStartedNanos));
    }

    private void runWorker(ExpediteState state, CouponIssue issue, InFlight entry, Map<String, String> mdc,
                           long enqueued, boolean reserved) {
        long claimId = state.claimId();
        long started = System.nanoTime();
        Map<String, String> previous = null;
        boolean delivered = false;
        boolean leaseAcquired = false;
        try {
            if (reserved) {
                record("reserve_started");
            }
            recordElapsed(workerQueueDuration, started - enqueued);
            previous = MDC.getCopyOfContextMap();
            restoreMdc(mdc);
            int acquired = issues.leaseForExpedite(
                    state.templateId(), state.userId(), state.requestKey(), claimId, state.attempts());
            if (acquired != 1) {
                delivered = readDeliveredQuietly(
                        state.templateId(), state.userId(), state.requestKey(), claimId, state.traceId());
                record(delivered ? "already_delivered" : "leased");
                return;
            }
            leaseAcquired = true;
            delivered = delivery.expediteLeased(issue);
            record(delivered ? "delivered" : "clock_deferred");
        } catch (RuntimeException failure) {
            record("failed");
            if (leaseAcquired && !(failure instanceof DataIntegrityViolationException)) {
                releaseLeaseQuietly(state, claimId);
            }
            delivered = readDeliveredQuietly(
                    state.templateId(), state.userId(), state.requestKey(), claimId, state.traceId());
            warnThrottled("Coupon expedite deferred claimId={} origin={} cause={}",
                    claimId, state.traceId(), failure);
        } finally {
            try {
                if (reserved) {
                    releaseReservation();
                }
                completeAndRemove(claimId, entry, delivered);
            } finally {
                restoreMdc(previous);
                recordDuration(workerDuration, started);
            }
        }
    }

    private void completeAndRemove(long claimId, InFlight entry, boolean delivered) {
        inFlight.remove(claimId, entry);
        entry.future.complete(delivered);
    }

    private void releaseLeaseQuietly(ExpediteState state, long claimId) {
        int backoffSeconds = releaseBackoffSeconds(state.attempts());
        try {
            issues.releaseExpediteLease(
                    state.templateId(), state.userId(), state.requestKey(), claimId, state.attempts(), backoffSeconds);
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite lease release failed claimId={} origin={} cause={}",
                    claimId, state.traceId(), failure);
        }
    }

    private boolean readDeliveredQuietly(long templateId, long buyer, String key, long claimId, String traceId) {
        try {
            var status = issues.receiptStatus(templateId, buyer, key);
            return status != null && status.claimId() == claimId && status.delivered();
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite receipt check failed claimId={} origin={} cause={}",
                    claimId, traceId, failure);
            return false;
        }
    }

    private CouponClaimReceipt awaitEntry(EntryFlight entry, long started) {
        try {
            return entry.future.get(remainingDeliveryWaitNanos(started), TimeUnit.NANOSECONDS).receipt();
        } catch (TimeoutException timedOut) {
            record(isShortWaitDeferral(started) ? "wait_deferred" : "timeout");
            long knownClaim = entry.claimId;
            if (knownClaim > 0) {
                return CouponClaimReceipt.of(knownClaim, false);
            }
            throw new CouponClaimThrottledException();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            record("timeout");
            long knownClaim = entry.claimId;
            if (knownClaim > 0) {
                return CouponClaimReceipt.of(knownClaim, false);
            }
            throw new CouponClaimThrottledException();
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new BizException(ResultCode.SYSTEM_ERROR);
        }
    }

    private CouponClaimReceipt await(long claimId, InFlight entry, long requestStartedNanos) {
        if (claimId <= 0) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "领券流水数据异常");
        }
        if (entry.future.isDone()) {
            return completedReceipt(claimId, entry);
        }
        long waitNanos = remainingDeliveryWaitNanos(requestStartedNanos);
        if (waitNanos <= 0L) {
            return deferredOrCompletedReceipt(claimId, entry, requestStartedNanos);
        }
        try {
            boolean delivered = Boolean.TRUE.equals(entry.future.get(waitNanos, TimeUnit.NANOSECONDS));
            return CouponClaimReceipt.of(claimId, delivered);
        } catch (TimeoutException timedOut) {
            return deferredOrCompletedReceipt(claimId, entry, requestStartedNanos);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            record("timeout");
            return CouponClaimReceipt.of(claimId, false);
        } catch (ExecutionException failed) {
            record("failed");
            return CouponClaimReceipt.of(claimId, false);
        }
    }

    private long remainingDeliveryWaitNanos(long requestStartedNanos) {
        long elapsed = Math.max(0L, System.nanoTime() - requestStartedNanos);
        return Math.max(0L, deliveryWaitNanos - elapsed);
    }

    private CouponClaimReceipt deferredOrCompletedReceipt(long claimId, InFlight entry, long requestStartedNanos) {
        if (entry.future.isDone()) {
            return completedReceipt(claimId, entry);
        }
        record(isShortWaitDeferral(requestStartedNanos) ? "wait_deferred" : "timeout");
        return CouponClaimReceipt.of(claimId, false);
    }

    private boolean isShortWaitDeferral(long requestStartedNanos) {
        return deliveryWaitNanos < timeoutNanos
                && Math.max(0L, System.nanoTime() - requestStartedNanos) < timeoutNanos;
    }

    private CouponClaimReceipt completedReceipt(long claimId, InFlight entry) {
        try {
            return CouponClaimReceipt.of(claimId, Boolean.TRUE.equals(entry.future.getNow(false)));
        } catch (RuntimeException failed) {
            record("failed");
            return CouponClaimReceipt.of(claimId, false);
        }
    }

    private OrderQueryResult loadValidatedOrder(String orderId, long buyer) {
        R<OrderQueryResult> reply;
        try {
            reply = orderFeignClient.getOrder(orderId, buyer);
        } catch (RuntimeException failure) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "暂时无法核实订单");
        }
        if (reply == null || !reply.isSuccess()) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "暂时无法核实订单");
        }
        OrderQueryResult order = reply.getData();
        if (order == null || !orderId.equals(order.getOrderId()) || !Long.valueOf(buyer).equals(order.getUserId())) {
            throw new BizException(ResultCode.NOT_FOUND);
        }
        if (!Integer.valueOf(ORDER_UNPAID).equals(order.getStatus())) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (order.getCouponId() != null) {
            throw new BizException(ResultCode.ORDER_COUPON_ALREADY_APPLIED);
        }
        return order;
    }

    private static void validateSnapshot(CouponClaimMessage snapshot, ExpediteState state, LocalDateTime now) {
        if (snapshot == null
                || !Objects.equals(snapshot.getId(), state.claimId())
                || !Objects.equals(snapshot.getTemplateId(), state.templateId())
                || !Objects.equals(snapshot.getUserId(), state.userId())
                || !Objects.equals(snapshot.getMerchantId(), state.merchantId())) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "领券快照不一致");
        }
        if (snapshot.getType() == null || snapshot.getCreateTime() == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "领券快照缺失关键字段");
        }
        if (!Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(snapshot.getStatus())) {
            throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
        }
        if (snapshot.getExpireTime() == null || !snapshot.getExpireTime().isAfter(now)) {
            throw new BizException(ResultCode.COUPON_EXPIRED);
        }
    }

    private static void validateOrderEligibility(CouponClaimMessage snapshot, OrderQueryResult order) {
        CouponPricing.requireMerchant(snapshot.getMerchantId(), order.getMerchantId());
        var rule = new CouponPricingRule(
                snapshot.getType(),
                snapshot.getDiscountValue(),
                snapshot.getMaxDiscountAmount(),
                snapshot.getThreshold(),
                snapshot.getTarget() == null ? CouponEnums.TARGET_ALL : snapshot.getTarget(),
                snapshot.getProductCode());
        CouponPricing.calculate(rule, order.getTotalAmount(), order.getProductCode());
    }

    private static String validateInputs(Long templateId, String key, String orderId) {
        if (templateId == null || templateId <= 0 || key == null || !TOKEN.matcher(key).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "需要有效的模板和 Idempotency-Key");
        }
        String trimmedOrderId = orderId == null ? "" : orderId.trim();
        if (!TOKEN.matcher(trimmedOrderId).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "需要有效的订单号");
        }
        return trimmedOrderId;
    }

    private static Counter registerRejectionCounter(MeterRegistry registry, String reason) {
        if (registry == null) {
            return null;
        }
        try {
            return registry.counter(REJECTIONS_METRIC, "reason", reason);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    private static Timer registerTimer(MeterRegistry registry, String phase) {
        if (registry == null) {
            return null;
        }
        try {
            return Timer.builder(DURATION_METRIC).tag("phase", phase)
                    .publishPercentileHistogram().register(registry);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    private static void restoreMdc(Map<String, String> context) {
        if (context == null) {
            MDC.clear();
        } else {
            MDC.setContextMap(context);
        }
    }

    private void record(String outcome) {
        var counter = counters.get(outcome);
        if (counter == null) {
            return;
        }
        try {
            counter.increment();
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite metric failed outcome={} phase={} cause={}", outcome, "counter", failure);
        }
    }

    private void recordRejection(String reason) {
        record("rejected");
        var counter = rejectionCounters.get(reason);
        if (counter == null) {
            return;
        }
        try {
            counter.increment();
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite metric failed outcome={} phase={} cause={}", reason, "rejection", failure);
        }
    }

    private void recordDuration(Timer timer, long started) {
        recordElapsed(timer, System.nanoTime() - started);
    }

    private void recordElapsed(Timer timer, long elapsedNanos) {
        if (timer == null) {
            return;
        }
        try {
            timer.record(Math.max(0L, elapsedNanos), TimeUnit.NANOSECONDS);
        } catch (RuntimeException failure) {
            warnThrottled("Coupon expedite metric failed outcome={} phase={} cause={}", "duration", "timer", failure);
        }
    }

    private void warnThrottled(String template, Object first, Object second, Throwable failure) {
        long now = System.nanoTime();
        long previous = lastWarnNanos.get();
        if (previous == 0L || now - previous >= WARN_INTERVAL_NANOS) {
            if (lastWarnNanos.compareAndSet(previous, now)) {
                log.warn(template, first, second, failure.getClass().getSimpleName());
                return;
            }
        }
        log.debug(template, first, second, failure.getClass().getSimpleName());
    }

    @Override
    @PreDestroy
    public void close() {
        pool.shutdown();
    }

    private record EntryKey(long templateId, long buyer, String key, String orderId, boolean preferReceipt) { }

    private record EntryResult(CouponClaimReceipt receipt, boolean signalEligible) { }

    private static EntryResult direct(CouponClaimReceipt receipt) {
        return new EntryResult(receipt, false);
    }

    private static final class EntryFlight {
        private final CompletableFuture<EntryResult> future = new CompletableFuture<>();
        private volatile long claimId;
        private boolean reserved;
    }

    private static final class InFlight {
        private final CompletableFuture<Boolean> future = new CompletableFuture<>();
    }
}
