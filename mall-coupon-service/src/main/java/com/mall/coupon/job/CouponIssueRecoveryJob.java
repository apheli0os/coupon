package com.mall.coupon.job;

import com.mall.common.util.PendingAgeCorrelator;
import com.mall.common.util.PendingAgeCorrelator.RawSample;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.service.impl.CouponIssueDelivery;
import com.mall.coupon.service.impl.CouponIssueLedger;
import com.mall.coupon.service.impl.CouponIssueMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

@Component
@Slf4j
public class CouponIssueRecoveryJob {
    private static final int PAGE = 128;
    private final CouponIssueLedger ledger;
    private final CouponIssueDelivery delivery;
    private final CouponIssueMapper issues;
    private final CouponIssueMetrics metrics;
    private final LongSupplier nanoClock;
    private final PendingAgeCorrelator correlator;

    @Autowired
    public CouponIssueRecoveryJob(CouponIssueLedger ledger, CouponIssueDelivery delivery,
            CouponIssueMapper issues, CouponIssueMetrics metrics,
            @Value("${mall.coupon.issue-observation-ms:15000}") long observationMillis) {
        this(ledger, delivery, issues, metrics, observationMillis, System::nanoTime);
    }

    public CouponIssueRecoveryJob(CouponIssueLedger ledger, CouponIssueDelivery delivery,
            CouponIssueMapper issues, CouponIssueMetrics metrics) {
        this(ledger, delivery, issues, metrics, 15_000L, System::nanoTime);
    }

    public CouponIssueRecoveryJob(CouponIssueLedger ledger, CouponIssueDelivery delivery,
            CouponIssueMapper issues, CouponIssueMetrics metrics, long observationMillis, LongSupplier nanoClock) {
        this.ledger = ledger;
        this.delivery = delivery;
        this.issues = issues;
        this.metrics = metrics;
        this.nanoClock = Objects.requireNonNull(nanoClock);
        long windowMs = Math.max(1_000L, observationMillis);
        this.correlator = new PendingAgeCorrelator(windowMs, TimeUnit.MILLISECONDS.toNanos(windowMs * 3L));
    }

    @Scheduled(fixedDelayString = "${mall.coupon.issue-recovery-ms:1000}", initialDelay = 5000)
    public void retry() {
        try {
            for (int i = 0; i < 4; i++) {
                var rows = ledger.lease(PAGE);
                if (!rows.isEmpty()) {
                    metrics.record("retry", rows.size());
                    delivery.recoverLeased(rows);
                }
                if (rows.size() < PAGE) {
                    break;
                }
            }
        } catch (RuntimeException failure) {
            metrics.record("recovery_error", 1);
            log.warn("Coupon issue recovery will retry after lease expiry", failure);
        }
    }

    @Scheduled(fixedDelayString = "${mall.coupon.issue-observation-ms:15000}", initialDelay = 1000)
    public void observe() {
        try {
            long count = issues.outstanding();
            long started = nanoClock.getAsLong();
            var sample = Objects.requireNonNull(issues.sampleBacklog(), "Missing coupon issue backlog sample");
            long finished = nanoClock.getAsLong();
            var eval = correlator.evaluate(started, finished, toRawSample(sample));
            metrics.observation(count, eval.effectiveAgeMillis(), eval.rawAgeMillis(), eval.clockShiftMillis(),
                    eval.sampleDurationMillis(), eval.anomalies());
        } catch (RuntimeException failure) {
            correlator.onSampleFailure();
            metrics.record("sampling_error", 1);
            log.warn("Coupon issuance sample unavailable", failure);
        }
    }

    private static RawSample toRawSample(CouponIssueMapper.BacklogSample sample) {
        if (sample.oldestClaimId() == null) {
            return RawSample.empty(sample.queryStartMillis(), sample.sampleEndMillis());
        }
        return RawSample.pending(sample.queryStartMillis(), sample.sampleEndMillis(),
                Long.toString(sample.oldestClaimId()),
                Objects.requireNonNull(sample.oldestAcceptedMillis()),
                sample.queryStartAgeMillis() == null ? 0L : sample.queryStartAgeMillis(),
                Objects.requireNonNull(sample.sampleEndAgeMillis()));
    }
}
