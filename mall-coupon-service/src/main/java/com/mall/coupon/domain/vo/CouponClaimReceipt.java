package com.mall.coupon.domain.vo;

import com.fasterxml.jackson.annotation.JsonInclude;

public record CouponClaimReceipt(String claimId, String userCouponId, State state,
                                 @JsonInclude(JsonInclude.Include.NON_NULL) Integer refusalCode) {
    public enum State { UNKNOWN, PENDING, DELIVERED, REJECTED, EXPIRED_UNDELIVERED }

    public CouponClaimReceipt(String claimId, String userCouponId, State state) {
        this(claimId, userCouponId, state, null);
    }

    public static CouponClaimReceipt unknown() {
        return new CouponClaimReceipt(null, null, State.UNKNOWN);
    }

    public static CouponClaimReceipt rejected(int code) {
        return new CouponClaimReceipt(null, null, State.REJECTED, code);
    }

    public static CouponClaimReceipt expiredUndelivered(long id) {
        String original = Long.toString(id);
        return new CouponClaimReceipt(original, original, State.EXPIRED_UNDELIVERED);
    }

    public static CouponClaimReceipt of(long id, boolean delivered) {
        String original = Long.toString(id);
        return new CouponClaimReceipt(original, original, delivered ? State.DELIVERED : State.PENDING);
    }
}
