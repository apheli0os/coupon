package com.mall.common.message;

import lombok.Data;

@Data
public class OrderRefundedMessage {

    private Long userId;
    private String orderId;
    private String refundId;
    private Boolean couponBound;
    private Long couponId;

    public RefundCouponBinding couponBinding() {
        if (Boolean.TRUE.equals(couponBound)) {
            if (couponId == null) {
                throw new IllegalArgumentException("bound refund requires a couponId");
            }
            return RefundCouponBinding.bound(couponId);
        }
        if (couponId != null) {
            throw new IllegalArgumentException("couponId requires a bound refund");
        }
        return couponBound == null ? RefundCouponBinding.unspecified() : RefundCouponBinding.unbound();
    }
}
