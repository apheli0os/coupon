package com.mall.coupon.service.impl;

import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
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
    private final Semaphore available;
    private final long timeoutMillis;
    private final Counter direct;
    private final Counter notified;
    private final Counter expired;

    private record Key(long template, long buyer, long claim) { }

    @Autowired
    public CouponDeliverySignals(MeterRegistry meters) {
        this(meters, 256, 100L);
    }

    CouponDeliverySignals(MeterRegistry meters, int slots, long timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
        available = new Semaphore(slots);
        direct = meters.counter(METRIC, "outcome", "direct");
        notified = meters.counter(METRIC, "outcome", "notified");
        expired = meters.counter(METRIC, "outcome", "timeout");
        meters.gauge(METRIC + ".waiting", available, permits -> slots - permits.availablePermits());
    }

    public CompletionStage<CouponClaimReceipt> await(long template, long buyer, CouponClaimReceipt receipt) {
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
        result.whenComplete((response, failure) -> {
            waiting.remove(key, result);
            available.release();
            count(response != null && response.state() == CouponClaimReceipt.State.DELIVERED ? notified : expired);
        });
        return result.completeOnTimeout(receipt, timeoutMillis, TimeUnit.MILLISECONDS);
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
