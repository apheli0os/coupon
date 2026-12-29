package com.mall.coupon.consumer;

import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.impl.GuardedCouponRedemption;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderPaidCouponSettleConsumerTest {

    @Test
    void timesEachNonemptyServiceDispatchOnceIncludingTheFailedGroup() {
        for (boolean enabled : List.of(false, true)) {
            var service = mock(CouponSettlementService.class);
            var guard = mock(GuardedCouponRedemption.class);
            when(guard.enabled()).thenReturn(enabled);
            var meters = new SimpleMeterRegistry();
            try {
                var listener = new OrderPaidCouponSettleConsumer(service, guard, meters);
                var timer = meters.get("mall.coupon.settlement.redemption.duration").timer();
                var message = new OrderPaidMessage();
                listener.onOrderPaid(List.of(message));
                assertEquals(0, timer.count());
                message.setUserId(5L);
                message.setOrderId("single");
                message.setCouponId(7L);
                listener.onOrderPaid(List.of(message));
                if (enabled) {
                    verify(service).settleBatchByOrders(List.of(message));
                } else {
                    verify(service).settleByOrder("single", 5L, 7L);
                }
                var group = List.of(message, message);
                var error = new IllegalStateException("unavailable");
                doThrow(error).when(service).settleBatchByOrders(group);
                assertSame(error, assertThrows(IllegalStateException.class, () -> listener.onOrderPaid(group)));
                assertEquals(2, timer.count());
            } finally {
                meters.close();
            }
        }
    }

    @Test
    void onOrderPaid_shouldSettleBoundOrdersAndSkipEmptyOrUnbound() {
        CouponSettlementService settlementService = mock(CouponSettlementService.class);
        OrderPaidCouponSettleConsumer consumer = new OrderPaidCouponSettleConsumer(settlementService);

        OrderPaidMessage bound = new OrderPaidMessage();
        bound.setOrderId("ORD-1");
        bound.setUserId(1001L);
        bound.setCouponId(501L);

        OrderPaidMessage unbound = new OrderPaidMessage();
        unbound.setOrderId("ORD-2");
        unbound.setUserId(1001L);

        OrderPaidMessage blank = new OrderPaidMessage();
        blank.setOrderId(" ");
        blank.setUserId(1001L);
        blank.setCouponId(502L);

        consumer.onOrderPaid(List.of(bound, unbound, blank));

        verify(settlementService).settleByOrder("ORD-1", 1001L, 501L);
        verify(settlementService, never()).settleByOrder("ORD-2", 1001L, null);
        verify(settlementService, never()).settleByOrder(" ", 1001L, 502L);
    }
}
