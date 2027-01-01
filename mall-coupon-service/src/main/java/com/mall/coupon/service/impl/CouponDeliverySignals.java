package com.mall.coupon.service.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.await-delivery", havingValue = "true")
public final class CouponDeliverySignals {
    private static final String METRIC = "mall.coupon.issue.receipt";
    private final ConcurrentHashMap<Key, LongConsumer> waiting = new ConcurrentHashMap<>();
    private final long graceDeadlineMillis;
    private final Semaphore available;
    private final Semaphore graceSlots;
    private final int gracePercent;
    private final Counter selected;
    private final Counter extended;
    private final Counter deliveredInGrace;
    private final long timeoutMillis;
    private final Counter direct;
    private final Counter notified;
    private final Counter expired;
    private final Counter early;
    private final Counter lateNear;
    private final Counter lateFar;
    private final Counter saturated;
    private final Counter duplicate;
    private final Counter cancelled;
    private final LongSupplier clock;
    private final Cache<Key, Confirmation> confirmedAt;
    private final Cache<Key, Long> timedOutAt;

    private record Key(long template, long buyer, long claim) { }

    private record Confirmation(long time, String requestKey) { }

    private Long confirmationTime(Key key) {
        var confirmation = confirmedAt.getIfPresent(key);
        return confirmation == null ? null : confirmation.time();
    }

    public boolean confirmed(long template, long buyer, long claim, String requestKey) {
        var confirmation = confirmedAt.getIfPresent(new Key(template, buyer, claim));
        return confirmation != null && requestKey != null && requestKey.equals(confirmation.requestKey());
    }

    public CouponDeliverySignals(MeterRegistry meters) {
        this(meters, 0);
    }

    public CouponDeliverySignals(MeterRegistry meters, int gracePercent) {
        this(meters, gracePercent, false);
    }

    @Autowired
    public CouponDeliverySignals(MeterRegistry meters,
                                 @Value("${mall.coupon.issue.delivery-grace-percent:0}") int gracePercent,
                                 @Value("${mall.coupon.issue.extended-delivery-budget:false}") boolean extendedBudget) {
        this(meters, 256, 100L, gracePercent, System::nanoTime, extendedBudget);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis) {
        this(meters, slots, timeoutMillis, 0);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis, int gracePercent) {
        this(meters, slots, timeoutMillis, gracePercent, System::nanoTime);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis, int gracePercent, LongSupplier clock) {
        this(meters, slots, timeoutMillis, gracePercent, clock, false);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis, int gracePercent,
                          LongSupplier clock, boolean extendedBudget) {
        graceDeadlineMillis = extendedBudget ? 350L : 250L;
        if (gracePercent < 0 || gracePercent > 100) {
            throw new IllegalArgumentException("Delivery grace percent must be in 0..100");
        }
        this.clock = clock;
        confirmedAt = Caffeine.newBuilder().maximumSize(8192).expireAfterWrite(Duration.ofSeconds(2))
                .ticker(clock::getAsLong).build();
        timedOutAt = Caffeine.newBuilder().maximumSize(8192).expireAfterWrite(Duration.ofSeconds(5))
                .ticker(clock::getAsLong).build();
        this.timeoutMillis = timeoutMillis;
        this.gracePercent = gracePercent;
        available = new Semaphore(slots);
        graceSlots = new Semaphore(slots / 2);
        meters.gauge(METRIC + ".grace.deadline.ms", this, signals -> signals.graceDeadlineMillis);
        meters.gauge(METRIC + ".grace.percent", this, signals -> signals.gracePercent);
        meters.gauge(METRIC + ".grace.waiting", graceSlots, permits -> slots / 2 - permits.availablePermits());
        selected = meters.counter(METRIC + ".grace.selected");
        extended = meters.counter(METRIC + ".grace.extended");
        deliveredInGrace = meters.counter(METRIC + ".grace.delivered");
        direct = meters.counter(METRIC, "outcome", "direct");
        notified = meters.counter(METRIC, "outcome", "notified");
        expired = meters.counter(METRIC, "outcome", "timeout");
        early = meters.counter(METRIC + ".signal", "reason", "early");
        lateNear = meters.counter(METRIC + ".signal", "reason", "late_near");
        lateFar = meters.counter(METRIC + ".signal", "reason", "late_far");
        saturated = meters.counter(METRIC + ".signal", "reason", "saturated");
        duplicate = meters.counter(METRIC + ".signal", "reason", "duplicate");
        cancelled = meters.counter(METRIC + ".signal", "reason", "cancelled");
        meters.gauge(METRIC + ".waiting", available, permits -> slots - permits.availablePermits());
    }

    public CompletionStage<CouponClaimReceipt> await(long template, long buyer, CouponClaimReceipt receipt) {
        return await(template, buyer, receipt, 0L);
    }

    static boolean graceEligible(long buyer, int percent) {
        return buyer > 0 && Math.floorMod(buyer, 100) * 37 % 100 < percent;
    }

    long notificationBudgetMillis(long admissionNanos) {
        long spent = TimeUnit.NANOSECONDS.toMillis(Math.max(0L, admissionNanos));
        return Math.max(timeoutMillis, graceDeadlineMillis - spent);
    }

    public CompletionStage<CouponClaimReceipt> await(long template, long buyer, CouponClaimReceipt receipt, long admissionNanos) {
        return awaitSince(template, buyer, receipt, clock.getAsLong() - Math.max(0, admissionNanos));
    }

    public CompletionStage<CouponClaimReceipt> awaitSince(long template, long buyer, CouponClaimReceipt receipt, long started) {
        long admissionNanos = Math.max(0, clock.getAsLong() - started);
        boolean candidate = graceEligible(buyer, gracePercent);
        if (candidate) {
            count(selected);
        }
        if (receipt.state() != CouponClaimReceipt.State.PENDING) {
            return immediate(receipt);
        }
        Key key = new Key(template, buyer, Long.parseLong(receipt.claimId()));
        if (!available.tryAcquire()) {
            count(saturated);
            return immediate(receipt);
        }
        var result = new CompletableFuture<CouponClaimReceipt>();
        LongConsumer notify = observed -> result.complete(CouponClaimReceipt.of(key.claim(), true));
        if (waiting.putIfAbsent(key, notify) != null) {
            available.release();
            count(duplicate);
            return immediate(receipt);
        }
        long budget = candidate ? notificationBudgetMillis(admissionNanos) : timeoutMillis;
        boolean longer = budget > timeoutMillis && graceSlots.tryAcquire();
        if (longer) {
            count(extended);
        }
        result.whenComplete((response, failure) -> {
            waiting.remove(key, notify);
            boolean delivered = response != null && response.state() == CouponClaimReceipt.State.DELIVERED;
            if (longer) {
                graceSlots.release();
                if (delivered) {
                    count(deliveredInGrace);
                }
            }
            available.release();
            if (failure != null) {
                count(cancelled);
                return;
            }
            if (!delivered) {
                timedOutAt.asMap().putIfAbsent(key, clock.getAsLong());
                observeLate(key, confirmationTime(key));
            }
            count(delivered ? notified : expired);
        });
        Long observed = confirmationTime(key);
        if (observed != null && observed - started > 0 && result.complete(CouponClaimReceipt.of(key.claim(), true))) {
            count(early);
        }
        return result.completeOnTimeout(receipt, longer ? budget : timeoutMillis, TimeUnit.MILLISECONDS);
    }

    Optional<CompletableFuture<CouponClaimReceipt>> awaitPending(long template, long buyer,
            CouponClaimReceipt receipt, long started, long budgetNanos) {
        if (receipt.state() != CouponClaimReceipt.State.PENDING || clock.getAsLong() - started >= budgetNanos) {
            return Optional.empty();
        }
        Key key = new Key(template, buyer, Long.parseLong(receipt.claimId()));
        if (!available.tryAcquire()) {
            return Optional.empty();
        }
        var result = new CompletableFuture<CouponClaimReceipt>();
        LongConsumer notify = observed -> {
            if (observed - started > 0) {
                result.complete(clock.getAsLong() - started < budgetNanos ? CouponClaimReceipt.of(key.claim(), true) : receipt);
            }
        };
        if (waiting.putIfAbsent(key, notify) != null) {
            available.release();
            return Optional.empty();
        }
        result.whenComplete((response, failure) -> {
            waiting.remove(key, notify);
            available.release();
        });
        Long observed = confirmationTime(key);
        if (observed != null) {
            notify.accept(observed);
        }
        long remaining = budgetNanos - Math.max(0L, clock.getAsLong() - started);
        if (remaining <= 0) {
            result.complete(receipt);
        } else {
            result.completeOnTimeout(receipt, remaining, TimeUnit.NANOSECONDS);
        }
        return Optional.of(result);
    }

    void afterConfirmation(List<CouponIssue> pending, int credited) {
        if (credited != pending.size()) {
            return;
        }
        for (var issue : pending) {
            notifyCommitted(new Key(issue.templateId(), issue.userId(), issue.claimId()), issue.requestKey());
        }
    }

    void afterWalletCommit(long template, List<RedisCouponGrants.Grant> grants) {
        for (var grant : grants) {
            notifyCommitted(new Key(template, grant.buyer(), grant.id()), grant.key());
        }
    }

    private void notifyCommitted(Key key, String requestKey) {
        long observed = clock.getAsLong();
        confirmedAt.put(key, new Confirmation(observed, requestKey));
        var notify = waiting.get(key);
        if (notify != null) {
            notify.accept(observed);
        }
        observeLate(key, observed);
    }

    private void observeLate(Key key, Long observed) {
        if (observed != null) {
            Long expiredAt = timedOutAt.getIfPresent(key);
            if (expiredAt != null && observed - expiredAt >= 0 && timedOutAt.asMap().remove(key, expiredAt)) {
                count(observed - expiredAt <= TimeUnit.MILLISECONDS.toNanos(150) ? lateNear : lateFar);
            }
        }
    }

    private CompletionStage<CouponClaimReceipt> immediate(CouponClaimReceipt receipt) {
        count(direct);
        return CompletableFuture.completedFuture(receipt);
    }

    private static void count(Counter counter) {
        try {
            counter.increment();
        } catch (RuntimeException ignored) {
        }
    }
}
