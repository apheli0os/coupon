package com.mall.coupon.service;

import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.RefundCouponBinding;

public interface CouponSettlementService {

    CouponLockResult lockCoupon(CouponLockRequest request);

    void settleByOrder(String orderId, Long userId, Long couponId);

    void unlockCoupon(CouponUnlockRequest request);

    void unlockOrRefundByOrder(String orderId, Long userId);

    void refundPaidOrder(long userId, String orderId, String refundId, RefundCouponBinding binding);

    int sweepExpiredLocks();
}
