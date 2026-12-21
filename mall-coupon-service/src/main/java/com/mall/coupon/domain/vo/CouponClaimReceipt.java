package com.mall.coupon.domain.vo;

public record CouponClaimReceipt(String claimId, String userCouponId, State state) {
    public enum State { PENDING, DELIVERED }

    public static CouponClaimReceipt of(long id, boolean delivered) {
        String original = Long.toString(id);
        return new CouponClaimReceipt(original, original, delivered ? State.DELIVERED : State.PENDING);
    }
}
