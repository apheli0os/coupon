package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPayments;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RefundDeliveryTest {

    @Test
    @SuppressWarnings("unchecked")
    void stableRefundReceiptSurvivesMissingAcknowledgementAndCannotBlockOtherRows() {
        var mapper = mock(LocalPaymentMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var orders = mock(SeckillOrderMapper.class);
        var meters = new SimpleMeterRegistry();
        var bound = new SeckillOrder();
        bound.setCouponId(101L);
        when(orders.findOwned("a", 3L)).thenReturn(bound);
        when(orders.findOwned("b", 4L)).thenReturn(new SeckillOrder());
        when(orders.findOwned("c", 5L)).thenReturn(new SeckillOrder());
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(3L, "a"), new Delivery(4L, "b"), new Delivery(5L, "c")));
        var success = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        String topic = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
        when(kafka.send(eq(topic), eq("a"), any())).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("ack missing")))
                .thenReturn(success);
        when(kafka.send(eq(topic), eq("b"), any())).thenReturn(success);
        when(kafka.send(eq(topic), eq("c"), any())).thenThrow(new IllegalStateException("buffer unavailable"));
        var relay = new RefundEventRelay(mapper, orders, kafka, meters);
        relay.relay();
        verify(mapper, never()).deliveredRefund(3L, "a");
        verify(mapper).deliveredRefund(4L, "b");
        verify(mapper).retryRefundEvent(3L, "a");
        verify(mapper).retryRefundEvent(5L, "c");
        relay.relay();
        verify(mapper).deliveredRefund(3L, "a");
        var events = ArgumentCaptor.forClass(OrderRefundedMessage.class);
        verify(kafka, times(2)).send(eq(topic), eq("a"), events.capture());
        assertEquals(List.of("a", "a"), events.getAllValues().stream().map(OrderRefundedMessage::getRefundId).toList());
        assertEquals(3L, events.getValue().getUserId());
        assertEquals(true, events.getValue().getCouponBound());
        assertEquals(101L, events.getValue().getCouponId());
        verify(kafka, times(2)).send(eq(topic), eq("b"), events.capture());
        assertEquals(false, events.getValue().getCouponBound());
        assertNull(events.getValue().getCouponId());
        assertEquals(3, result(meters, "ack"));
        assertEquals(3, result(meters, "failed"));
        assertEquals(0, result(meters, "missing_order"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingOrderAndLookupFailureBackOffWhileLaterOrderSends() {
        var mapper = mock(LocalPaymentMapper.class);
        var orders = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var meters = new SimpleMeterRegistry();
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(1, "missing"), new Delivery(2, "failed"), new Delivery(3, "ready")));
        when(orders.findOwned("failed", 2)).thenThrow(new IllegalStateException("lookup unavailable"));
        when(orders.findOwned("ready", 3)).thenReturn(new SeckillOrder());
        String topic = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
        when(kafka.send(eq(topic), eq("ready"), any())).thenReturn(CompletableFuture.completedFuture(null));

        new RefundEventRelay(mapper, orders, kafka, meters).relay();

        verify(orders).findOwned("missing", 1);
        verify(mapper).retryRefundEvent(1, "missing");
        verify(mapper).retryRefundEvent(2, "failed");
        verify(mapper, never()).deliveredRefund(1, "missing");
        verify(mapper, never()).deliveredRefund(2, "failed");
        verify(kafka, never()).send(eq(topic), eq("missing"), any());
        verify(kafka, never()).send(eq(topic), eq("failed"), any());
        verify(mapper).deliveredRefund(3, "ready");
        assertEquals(1, result(meters, "ack"));
        assertEquals(1, result(meters, "failed"));
        assertEquals(1, result(meters, "missing_order"));
    }

    private static double result(SimpleMeterRegistry meters, String result) {
        return meters.get("mall.order.refund.relay").tag("result", result).counter().count();
    }

    @Test
    void failedMerchantCallbackDoesNotBlockLaterOrders() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        when(mapper.due()).thenReturn(List.of(new Delivery(3, "a"), new Delivery(4, "b")));
        when(payments.deliver(3, "a")).thenThrow(new IllegalStateException("DB unavailable"));
        new LocalPaymentDeliveryJob(mapper, payments).retryDue();
        verify(mapper).backoff(3, "a");
        verify(payments).deliver(4, "b");
    }
}
