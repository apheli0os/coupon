package com.mall.coupon.consumer;

import com.mall.common.message.OrderRefundedMessage;
import com.mall.coupon.service.CouponSettlementService;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class OrderRefundedCouponConsumerTest {
    private final CouponSettlementService settlements = mock();
    private final OrderRefundedCouponConsumer consumer = new OrderRefundedCouponConsumer(settlements);

    @Test
    void aRefundRequiresAllOriginalIdentifiersBeforeTouchingTheWallet() {
        assertThrows(IllegalArgumentException.class, () -> consumer.accept(Collections.singletonList(null)));
        var event = new OrderRefundedMessage();
        assertThrows(IllegalArgumentException.class, () -> consumer.accept(List.of(event)));
        event.setUserId(9L);
        assertThrows(IllegalArgumentException.class, () -> consumer.accept(List.of(event)));
        event.setOrderId("origin");
        event.setRefundId(" ");
        assertThrows(IllegalArgumentException.class, () -> consumer.accept(List.of(event)));
        verifyNoInteractions(settlements);
        event.setRefundId("refund");
        consumer.accept(List.of(event, event));
        verify(settlements, times(2)).refundPaidOrder(9L, "origin", "refund");
    }
}
