package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

class OrderEventRelayTest {

    @Test
    @SuppressWarnings("unchecked")
    void idlePollProbesOnceAndImmediatelyDrainsANewRowWithoutSuppressingExplicitWake() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 512, 32);
        when(mapper.firstPendingFlag()).thenReturn(null, 1);
        relay.poll();
        relay.poll();
        verify(mapper, times(5)).pendingEvents(org.mockito.ArgumentMatchers.anyInt(), any(), any(), eq(512));
        var row = new SeckillOrder();
        row.setOrderId("new");
        row.setUserId(12L);
        row.setEventFlags(1);
        when(mapper.pendingEvents(1, null, null, 512)).thenReturn(List.of(row)).thenReturn(List.of());
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("new"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        relay.poll();
        verify(mapper).acknowledgeEvents(1, List.of(row));
        relay.poll();
        relay.publishPending();
        verify(mapper, times(2)).firstPendingFlag();
        verify(mapper, times(20)).pendingEvents(org.mockito.ArgumentMatchers.anyInt(), any(), any(), eq(512));
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesUnconfirmedEventsWithoutClearingANewPayment() {
        SeckillOrderMapper mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 512, 32);
        var row = new SeckillOrder();
        row.setOrderId("42");
        row.setUserId(7L);
        row.setCouponId(99L);
        row.setPayTime(LocalDateTime.of(2026, 1, 1, 1, 0));
        row.setEventFlags(3);
        when(mapper.pendingEvents(3, null, null, 512)).thenReturn(List.of(row));
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("42"), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("ack lost"))).thenReturn(ack);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq("42"), any())).thenReturn(ack);
        relay.publishPending();
        verify(mapper, never()).acknowledgeEvents(1, List.of(row));
        verify(mapper).acknowledgeEvents(2, List.of(row));
        var paid = ArgumentCaptor.forClass(OrderPaidMessage.class);
        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq("42"), paid.capture());
        assertEquals(99L, paid.getValue().getCouponId());
        assertEquals(row.getPayTime(), paid.getValue().getPayTime());
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(row));
    }

    @Test
    @SuppressWarnings("unchecked")
    void skipsAnEntireUnconfirmedPageAndReturnsToItOnTheNextSweep() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 2, 32);
        var blocked = List.of(order(1, 1), order(2, 1));
        var healthy = List.of(order(3, 1), order(4, 1));
        when(mapper.pendingEvents(1, null, null, 2)).thenReturn(blocked, List.of(blocked.get(0)));
        when(mapper.lastPendingOrder(1)).thenReturn(healthy.get(1).getOrderId());
        when(mapper.pendingEvents(1, blocked.get(1).getOrderId(), healthy.get(1).getOrderId(), 2))
                .thenReturn(healthy);
        var unavailable = new IllegalStateException("Partition unavailable");
        unavailable.setStackTrace(new StackTraceElement[0]);
        var failed = CompletableFuture.<SendResult<String, Object>>failedFuture(unavailable);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), any(String.class), any())).thenReturn(failed);
        for (var row : healthy) {
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(row.getOrderId()), any())).thenReturn(ack);
        }

        relay.publishPending();
        verify(mapper).pendingEvents(1, null, null, 2);
        verify(mapper).acknowledgeEvents(1, healthy);
        verify(mapper, never()).acknowledgeEvents(1, blocked);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(blocked.get(0).getOrderId()), any()))
                .thenReturn(ack);
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(blocked.get(0)));
        verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED),
                eq(blocked.get(0).getOrderId()), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void drainsSeveralPagesPerTickAndVisitsOtherFlagsBeforeReturningToCreated() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 1, 2);
        var first = order(1, 1);
        var second = order(2, 1);
        var third = order(3, 1);
        var paid = order(4, 2);
        var cancelled = order(5, 4);
        String through = third.getOrderId();
        when(mapper.pendingEvents(1, null, null, 1)).thenReturn(List.of(first), List.of());
        when(mapper.lastPendingOrder(1)).thenReturn(through);
        when(mapper.pendingEvents(1, first.getOrderId(), through, 1)).thenReturn(List.of(second));
        when(mapper.pendingEvents(1, second.getOrderId(), through, 1)).thenReturn(List.of(third));
        when(mapper.pendingEvents(2, null, null, 1)).thenReturn(List.of(paid), List.of());
        when(mapper.pendingEvents(4, null, null, 1)).thenReturn(List.of(cancelled), List.of());
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));

        relay.publishPending();

        var order = inOrder(mapper);
        order.verify(mapper).acknowledgeEvents(1, List.of(first));
        order.verify(mapper).acknowledgeEvents(2, List.of(paid));
        order.verify(mapper).acknowledgeEvents(4, List.of(cancelled));
        order.verify(mapper).acknowledgeEvents(1, List.of(second));
        verify(mapper, never()).pendingEvents(1, second.getOrderId(), through, 1);

        relay.publishPending();

        verify(mapper).acknowledgeEvents(1, List.of(third));
    }

    @Test
    @SuppressWarnings("unchecked")
    void keysProjectionEventsByActivityAndPaymentsByOrder() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var createdAndPaid = order(1, 3);
        createdAndPaid.setActivityId(81L);
        var cancelled = order(2, 4);
        cancelled.setActivityId(81L);
        cancelled.setStockBucket(-1);
        when(mapper.pendingEvents(3, null, null, 512)).thenReturn(List.of(createdAndPaid));
        when(mapper.pendingEvents(4, null, null, 512)).thenReturn(List.of(cancelled));
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));

        new OrderEventRelay(mapper, kafka, 512, 32).publishPending();

        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("81"), any());
        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_DURABLE_CANCEL), eq("81"), any());
        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq(createdAndPaid.getOrderId()), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousFailureKeepsOnlyItsOwnEventPending() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var rows = List.of(order(1, 3), order(2, 3));
        when(mapper.pendingEvents(3, null, null, 512)).thenReturn(rows);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(ack);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(rows.get(0).getOrderId()), any()))
                .thenThrow(new IllegalStateException("Synchronous rejection"));

        new OrderEventRelay(mapper, kafka, 512, 32).publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(rows.get(1)));
        verify(mapper).acknowledgeEvents(2, rows);
    }

    @Test
    @SuppressWarnings("unchecked")
    void acknowledgesMultipleEventFlagsInOneTransactionPerRound() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var commits = new java.util.concurrent.atomic.AtomicInteger();
        org.springframework.transaction.support.TransactionOperations transactions =
                new org.springframework.transaction.support.TransactionOperations() {
                    @Override
                    public <T> T execute(org.springframework.transaction.support.TransactionCallback<T> action) {
                        commits.incrementAndGet();
                        return action.doInTransaction(null);
                    }
                };
        var created = order(1, 1);
        var paid = order(2, 2);
        var both = order(3, 3);
        when(mapper.pendingEvents(1, null, null, 512)).thenReturn(List.of(created));
        when(mapper.pendingEvents(2, null, null, 512)).thenReturn(List.of(paid));
        when(mapper.pendingEvents(3, null, null, 512)).thenReturn(List.of(both));
        when(mapper.lockAcknowledgeableEvents(1, List.of(created))).thenReturn(List.of(created));
        when(mapper.lockAcknowledgeableEvents(2, List.of(paid))).thenReturn(List.of(paid));
        when(mapper.lockAcknowledgeableEvents(1, List.of(both))).thenReturn(List.of());
        when(mapper.lockAcknowledgeableEvents(2, List.of(both))).thenReturn(List.of(both));
        when(kafka.send(any(String.class), any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        new OrderEventRelay(mapper, kafka, transactions, 512, 32).publishPending();

        assertEquals(1, commits.get());
        verify(mapper).acknowledgeEvents(1, List.of(created));
        verify(mapper).acknowledgeEvents(2, List.of(paid));
        verify(mapper, never()).acknowledgeEvents(1, List.of(both));
        verify(mapper).acknowledgeEvents(2, List.of(both));
    }

    private static SeckillOrder order(int id, int flags) {
        var row = new SeckillOrder();
        row.setOrderId("%04d".formatted(id));
        row.setUserId((long) id);
        row.setEventFlags(flags);
        return row;
    }
}
