package com.mall.coupon.domain.model;

import com.mall.coupon.domain.vo.CouponClaimReceipt;

public record CouponIssue(long claimId, long templateId, long userId, Long merchantId, String requestKey,
                          long userOrdinal, String payload, String traceId, int attempts, boolean delivered) {

    public CouponClaimReceipt receipt() {
        return CouponClaimReceipt.of(claimId, delivered);
    }
}
