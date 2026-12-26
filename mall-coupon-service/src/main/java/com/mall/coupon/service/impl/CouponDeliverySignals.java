package com.mall.coupon.service.impl;

import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.await-delivery", havingValue = "true")
public final class CouponDeliverySignals {
    private static final String METRIC = "mall.coupon.issue.receipt";
    private final ConcurrentHashMap<Key, CompletableFuture<CouponClaimReceipt>> waiting = new ConcurrentHashMap<>();
    private static final long GRACE_DEADLINE_MS = 250L;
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

    private record Key(long template, long buyer, long claim) { }

    public CouponDeliverySignals(MeterRegistry meters) {
        this(meters, 0);
    }

    @Autowired
    public CouponDeliverySignals(MeterRegistry meters,
                                 @Value("${mall.coupon.issue.delivery-grace-percent:0}") int gracePercent) {
        this(meters, 256, 100L, gracePercent);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis) {
        this(meters, slots, timeoutMillis, 0);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis, int gracePercent) {
        if (gracePercent < 0 || gracePercent > 100) {
            throw new IllegalArgumentException("Delivery grace percent must be in 0..100");
        }
        this.timeoutMillis = timeoutMillis;
        this.gracePercent = gracePercent;
        available = new Semaphore(slots);
        graceSlots = new Semaphore(slots / 2);
        meters.gauge(METRIC + ".grace.percent", this, signals -> signals.gracePercent);
        meters.gauge(METRIC + ".grace.waiting", graceSlots, permits -> slots / 2 - permits.availablePermits());
        selected = meters.counter(METRIC + ".grace.selected");
        extended = meters.counter(METRIC + ".grace.extended");
        deliveredInGrace = meters.counter(METRIC + ".grace.delivered");
        direct = meters.counter(METRIC, "outcome", "direct");
        notified = meters.counter(METRIC, "outcome", "notified");
        expired = meters.counter(METRIC, "outcome", "timeout");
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
        return Math.max(timeoutMillis, GRACE_DEADLINE_MS - spent);
    }

    public CompletionStage<CouponClaimReceipt> await(long template, long buyer, CouponClaimReceipt receipt, long admissionNanos) {
        boolean candidate = graceEligible(buyer, gracePercent);
        if (candidate) {
            count(selected);
        }
        if (receipt.state() != CouponClaimReceipt.State.PENDING) {
            return immediate(receipt);
        }
        Key key = new Key(template, buyer, Long.parseLong(receipt.claimId()));
        if (!available.tryAcquire()) {
            return immediate(receipt);
        }
        var result = new CompletableFuture<CouponClaimReceipt>();
        if (waiting.putIfAbsent(key, result) != null) {
            available.release();
            return immediate(receipt);
        }
        long budget = candidate ? notificationBudgetMillis(admissionNanos) : timeoutMillis;
        boolean longer = budget > timeoutMillis && graceSlots.tryAcquire();
        if (longer) {
            count(extended);
        }
        result.whenComplete((response, failure) -> {
            waiting.remove(key, result);
            boolean delivered = response != null && response.state() == CouponClaimReceipt.State.DELIVERED;
            if (longer) {
                graceSlots.release();
                if (delivered) {
                    count(deliveredInGrace);
                }
            }
            available.release();
            count(delivered ? notified : expired);
        });
        return result.completeOnTimeout(receipt, longer ? budget : timeoutMillis, TimeUnit.MILLISECONDS);
    }

    void afterConfirmation(List<CouponIssue> pending, int credited) {
        if (credited != pending.size() || waiting.isEmpty()) {
            return;
        }
        for (var issue : pending) {
            var result = waiting.get(new Key(issue.templateId(), issue.userId(), issue.claimId()));
            if (result != null) {
                result.complete(CouponClaimReceipt.of(issue.claimId(), true));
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
