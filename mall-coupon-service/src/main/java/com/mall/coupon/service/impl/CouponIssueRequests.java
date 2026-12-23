package com.mall.coupon.service.impl;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.regex.Pattern;

@Slf4j
@Service
@RequiredArgsConstructor
public class CouponIssueRequests {
    private static final Pattern KEY = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private final CouponIssueLedger ledger;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueMetrics metrics;
    private final BusinessMetrics businessMetrics;
    private final KafkaTemplate<String, Object> kafka;
    private final CouponIssueBatcher batcher;

    public CouponClaimReceipt lookup(long template, String key) {
        validate(template, key);
        return ledger.receipt(template, UserContext.getRequired(), key);
    }

    @SentinelResource(value = "couponClaim", blockHandler = "blocked")
    public CouponClaimReceipt accept(long template, String key) {
        validate(template, key);
        return issue(template, key);
    }

    public void acceptUnkeyed(long template) {
        if (template <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        issue(template, "!" + UUID.randomUUID());
    }

    private CouponClaimReceipt issue(long template, String key) {
        long buyer = UserContext.getRequired();
        var decision = batcher.accept(template, buyer, key, this::throttled);
        var row = decision.issue();
        if (decision.created()) {
            businessMetrics.recordCouponClaim();
            log.debug("Coupon issue accepted claimId={} origin={}", row.claimId(), row.traceId());
            try {
                kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(row.claimId()), snapshots.decode(row))
                        .whenComplete((result, failure) -> {
                            if (failure != null) {
                                metrics.record("dispatch_failed", 1);
                                log.warn("Issue dispatch deferred claimId={} origin={}", row.claimId(), row.traceId());
                            }
                        });
            } catch (RuntimeException failure) {
                metrics.record("dispatch_failed", 1);
                log.warn("Issue dispatch deferred claimId={} origin={}", row.claimId(), row.traceId(), failure);
            }
        } else {
            metrics.record("key_reused", 1);
        }
        return row.receipt();
    }

    public CouponClaimReceipt blocked(long template, String key, BlockException failure) {
        throw sentinelBlocked();
    }

    CouponClaimThrottledException sentinelBlocked() {
        metrics.record("sentinel_rejected", 1);
        return throttled();
    }

    private CouponClaimThrottledException throttled() {
        metrics.record("throttled", 1);
        return new CouponClaimThrottledException();
    }

    private static void validate(long template, String key) {
        if (template <= 0 || key == null || !KEY.matcher(key).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "需要有效的模板和 Idempotency-Key");
        }
    }
}
