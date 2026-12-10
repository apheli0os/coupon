package com.mall.coupon.consumer;

import com.mall.common.message.RefundCouponBinding;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.coupon.service.CouponSettlementService;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class OrderRefundedCouponConsumerTest {
    @Test
    void delegatesTheOriginalIdentifiersToTheSettlementTransaction() {
        var settlements = mock(CouponSettlementService.class);
        var event = new OrderRefundedMessage();
        event.setUserId(9L);
        event.setOrderId("origin");
        event.setRefundId("refund");
        event.setCouponBound(true);
        event.setCouponId(42L);
        new OrderRefundedCouponConsumer(settlements).accept(event);
        verify(settlements).refundPaidOrder(9L, "origin", "refund", RefundCouponBinding.bound(42L));
    }
}
