package com.mall.coupon.service;

import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.RefundCouponBinding;

import java.util.List;

public interface CouponSettlementService {

    CouponLockResult lockCoupon(CouponLockRequest request);

    CouponLockBatchResult lockBatch(CouponLockBatchRequest request);

    void settleByOrder(String orderId, Long userId, Long couponId);

    default void settleBatchByOrders(List<OrderPaidMessage> messages) {
        if (messages == null) {
            return;
        }
        for (OrderPaidMessage msg : messages) {
            if (msg != null && msg.getOrderId() != null && !msg.getOrderId().isBlank() && msg.getCouponId() != null) {
                settleByOrder(msg.getOrderId(), msg.getUserId(), msg.getCouponId());
            }
        }
    }

    void unlockCoupon(CouponUnlockRequest request);

    void unlockOrRefundByOrder(String orderId, Long userId);

    void refundPaidOrder(long userId, String orderId, String refundId, RefundCouponBinding binding);

    int sweepExpiredLocks();
}
