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
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class RefundDeliveryTest {

    @Test
    void stableRefundReceiptSurvivesMissingAcknowledgementAndCannotBlockOtherRows() {
        var mapper = mock(LocalPaymentMapper.class);
        KafkaTemplate<String, Object> kafka = mock();
        var orders = mock(SeckillOrderMapper.class);
        var meters = new SimpleMeterRegistry();
        when(orders.findOwned("a", 3L)).thenReturn(order(3, "a", 101L));
        when(orders.findOwned("b", 4L)).thenReturn(order(4, "b", null));
        when(orders.findOwned("c", 5L)).thenReturn(order(5, "c", null));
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
        var keys = ArgumentCaptor.forClass(String.class);
        var events = ArgumentCaptor.forClass(OrderRefundedMessage.class);
        verify(kafka, times(6)).send(eq(topic), keys.capture(), events.capture());
        assertEquals(List.of("a", "b", "c", "a", "b", "c"), keys.getAllValues());
        var batch = List.of(event(3, "a", 101L), event(4, "b", null), event(5, "c", null));
        assertEquals(batch, events.getAllValues().subList(0, 3));
        assertEquals(batch, events.getAllValues().subList(3, 6));
        assertEquals(3, result(meters, "ack"));
        assertEquals(3, result(meters, "failed"));
        assertEquals(0, result(meters, "missing_order"));
    }

    @Test
    void missingOrderAndLookupFailureBackOffWhileLaterOrderSends() {
        var mapper = mock(LocalPaymentMapper.class);
        var orders = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock();
        var meters = new SimpleMeterRegistry();
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(1, "missing"), new Delivery(2, "failed"), new Delivery(3, "ready")));
        when(orders.findOwned("failed", 2)).thenThrow(new IllegalStateException("lookup unavailable"));
        when(orders.findOwned("ready", 3)).thenReturn(order(3, "ready", null));
        String topic = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
        when(kafka.send(eq(topic), eq("ready"), any())).thenReturn(CompletableFuture.completedFuture(null));

        new RefundEventRelay(mapper, orders, kafka, meters).relay();

        var sequence = inOrder(orders, mapper, kafka);
        sequence.verify(orders).findOwned("missing", 1);
        sequence.verify(mapper).retryRefundEvent(1, "missing");
        sequence.verify(orders).findOwned("failed", 2);
        sequence.verify(mapper).retryRefundEvent(2, "failed");
        sequence.verify(orders).findOwned("ready", 3);
        sequence.verify(kafka).send(topic, "ready", event(3, "ready", null));
        verify(mapper, never()).deliveredRefund(1, "missing");
        verify(mapper, never()).deliveredRefund(2, "failed");
        verify(kafka, never()).send(eq(topic), eq("missing"), any());
        verify(kafka, never()).send(eq(topic), eq("failed"), any());
        verify(mapper).deliveredRefund(3, "ready");
        assertEquals(1, result(meters, "ack"));
        assertEquals(1, result(meters, "failed"));
        assertEquals(1, result(meters, "missing_order"));
    }

    @Test
    void caseMismatchedOwnedOrderBacksOffWithoutSending() {
        assertRejectedOrder(order(3, "READY", 101L), "missing_order");
    }

    @Test
    void nonPositiveCouponIdBacksOffWithoutSending() {
        assertRejectedOrder(order(3, "ready", 0L), "failed");
        assertRejectedOrder(order(3, "ready", -1L), "failed");
    }

    private static void assertRejectedOrder(SeckillOrder order, String rejection) {
        var mapper = mock(LocalPaymentMapper.class);
        var orders = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock();
        var meters = new SimpleMeterRegistry();
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(3, "ready")));
        when(orders.findOwned("ready", 3)).thenReturn(order);

        new RefundEventRelay(mapper, orders, kafka, meters).relay();

        verify(mapper).retryRefundEvent(3, "ready");
        verify(mapper, never()).deliveredRefund(3, "ready");
        verifyNoInteractions(kafka);
        assertEquals(1, result(meters, rejection));
        assertEquals(0, result(meters, "ack"));
        assertEquals(1, result(meters, "failed") + result(meters, "missing_order"));
    }

    private static SeckillOrder order(long user, String id, Long coupon) {
        var order = new SeckillOrder();
        order.setUserId(user);
        order.setOrderId(id);
        order.setCouponId(coupon);
        return order;
    }

    private static OrderRefundedMessage event(long user, String id, Long coupon) {
        var event = new OrderRefundedMessage();
        event.setUserId(user);
        event.setOrderId(id);
        event.setRefundId(id);
        event.setCouponBound(coupon != null);
        event.setCouponId(coupon);
        return event;
    }

    private static double result(SimpleMeterRegistry meters, String result) {
        return meters.get("mall.order.refund.relay").tag("result", result).counter().count();
    }

    private static List<Delivery> page(int first) {
        return IntStream.range(first, first + 50).mapToObj(i -> new Delivery(i, "p" + i)).toList();
    }

    @Test
    void defaultRecoveryOnlyReadsMorePagesWhenThereIsBacklog() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        var job = new LocalPaymentDeliveryJob(mapper, payments, new SimpleMeterRegistry());
        when(mapper.due()).thenReturn(List.of()).thenReturn(page(1)).thenReturn(page(51))
                .thenReturn(page(101)).thenReturn(page(151)).thenReturn(page(201));
        job.retryDue();
        verify(mapper).due();
        job.retryDue();
        verify(mapper, times(5)).due();
        verify(payments).deliver(200, "p200");
    }

    @Test
    void recoveryBoundsTheTickAndStopsAfterAPartialPage() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        var registry = new SimpleMeterRegistry();
        assertThrows(IllegalArgumentException.class, () -> new LocalPaymentDeliveryJob(mapper, payments, registry, 0));
        assertThrows(IllegalArgumentException.class, () -> new LocalPaymentDeliveryJob(mapper, payments, registry, 5));
        when(mapper.due()).thenReturn(page(1)).thenReturn(page(51)).thenReturn(List.of(new Delivery(101, "p101")));
        var job = new LocalPaymentDeliveryJob(mapper, payments, registry, 2);
        job.retryDue();
        verify(mapper, times(2)).due();
        verify(payments).deliver(100, "p100");
        verify(payments, never()).deliver(101, "p101");
        job.retryDue();
        verify(mapper, times(3)).due();
        verify(payments).deliver(101, "p101");
    }

    @Test
    void overlappingPagesDoNotRepeatDispatchOrStarveOtherItems() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        when(mapper.due()).thenReturn(page(1)).thenReturn(page(50));
        when(payments.republishIfPending(any())).thenReturn(true);
        new LocalPaymentDeliveryJob(mapper, payments, new SimpleMeterRegistry(), 4).retryDue();
        verify(mapper, times(2)).due();
        verify(payments, times(99)).republishIfPending(any());
        verify(payments).republishIfPending(new Delivery(50, "p50"));
        verify(payments).republishIfPending(new Delivery(99, "p99"));
    }

    @Test
    void fullPageFailureDoesNotBlockTheTailOrStartAnotherPage() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        when(mapper.due()).thenReturn(page(1));
        when(payments.deliver(1, "p1")).thenThrow(new IllegalStateException());
        new LocalPaymentDeliveryJob(mapper, payments, new SimpleMeterRegistry(), 4).retryDue();
        verify(mapper).due();
        verify(mapper).backoff(1, "p1");
        verify(payments).deliver(50, "p50");
    }

    @Test
    void failedMerchantBackoffPreservesLaterCallbacks() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        when(mapper.due()).thenReturn(List.of(new Delivery(3, "a"), new Delivery(4, "b")));
        when(payments.deliver(3, "a")).thenThrow(new IllegalStateException("merchant commit unknown"));
        when(mapper.backoff(3, "a")).thenThrow(new IllegalStateException("backoff unavailable"));
        var meters = new SimpleMeterRegistry();
        new LocalPaymentDeliveryJob(mapper, payments, meters).retryDue();
        assertEquals(1, writeFailures(meters, "payment_backoff"));
        verify(mapper).backoff(3, "a");
        verify(payments).deliver(4, "b");
    }

    @Test
    void failedRefundBackoffOrAckCannotBlockAnotherReadyOrder() {
        var mapper = mock(LocalPaymentMapper.class);
        var orders = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock();
        var meters = new SimpleMeterRegistry();
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(1, "missing"), new Delivery(2, "sent"),
                new Delivery(3, "failed"), new Delivery(4, "last")));
        when(orders.findOwned("sent", 2)).thenReturn(order(2, "sent", 2L));
        when(orders.findOwned("failed", 3)).thenReturn(order(3, "failed", 3L));
        when(orders.findOwned("last", 4)).thenReturn(order(4, "last", 4L));
        var success = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        var topic = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
        when(kafka.send(eq(topic), eq("sent"), any())).thenReturn(success);
        when(kafka.send(eq(topic), eq("failed"), any())).thenThrow(new IllegalStateException("producer unavailable"));
        when(kafka.send(eq(topic), eq("last"), any())).thenReturn(success);
        when(mapper.retryRefundEvent(1, "missing")).thenThrow(new IllegalStateException("backoff failed"));
        when(mapper.deliveredRefund(2, "sent")).thenThrow(new IllegalStateException("unknown ack commit"));
        when(mapper.retryRefundEvent(3, "failed")).thenThrow(new IllegalStateException("backoff failed"));
        new RefundEventRelay(mapper, orders, kafka, meters).relay();
        verify(mapper).deliveredRefund(4, "last");
        verify(mapper, never()).retryRefundEvent(2, "sent");
        verify(mapper, never()).deliveredRefund(3, "failed");
        assertEquals(2, result(meters, "ack"));
        assertEquals(2, writeFailures(meters, "refund_backoff"));
        assertEquals(1, writeFailures(meters, "refund_ack"));
    }

    private static double writeFailures(SimpleMeterRegistry meters, String operation) {
        return meters.get("mall.order.recovery.write.failures").tag("operation", operation).counter().count();
    }

    @Test
    void failedMerchantCallbackDoesNotBlockLaterOrders() {
        var mapper = mock(LocalPaymentMapper.class);
        var payments = mock(LocalPayments.class);
        when(mapper.due()).thenReturn(List.of(new Delivery(3, "a"), new Delivery(4, "b")));
        when(payments.deliver(3, "a")).thenThrow(new IllegalStateException("DB unavailable"));
        new LocalPaymentDeliveryJob(mapper, payments, new SimpleMeterRegistry()).retryDue();
        verify(mapper).backoff(3, "a");
        verify(payments).deliver(4, "b");
    }
}
