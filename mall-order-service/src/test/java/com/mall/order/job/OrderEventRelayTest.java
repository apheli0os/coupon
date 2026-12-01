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
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

class OrderEventRelayTest {

    @Test
    @SuppressWarnings("unchecked")
    void retriesUnconfirmedEventsWithoutClearingANewPayment() {
        SeckillOrderMapper mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka);
        var row = new SeckillOrder();
        row.setOrderId("42");
        row.setUserId(7L);
        row.setCouponId(99L);
        row.setPayTime(LocalDateTime.of(2026, 1, 1, 1, 0));
        row.setEventFlags(3);
        when(mapper.pendingEvents(3, null, null, 256)).thenReturn(List.of(row));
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
        var relay = new OrderEventRelay(mapper, kafka);
        var blocked = IntStream.rangeClosed(1, 256).mapToObj(id -> order(id, 1)).toList();
        var healthy = order(257, 1);
        when(mapper.pendingEvents(1, null, null, 256)).thenReturn(blocked, List.of(blocked.get(0)));
        when(mapper.lastPendingOrder(1)).thenReturn(healthy.getOrderId());
        when(mapper.pendingEvents(1, blocked.get(255).getOrderId(), healthy.getOrderId(), 256))
                .thenReturn(List.of(healthy));
        var unavailable = new IllegalStateException("Partition unavailable");
        unavailable.setStackTrace(new StackTraceElement[0]);
        var failed = CompletableFuture.<SendResult<String, Object>>failedFuture(unavailable);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), any(String.class), any())).thenReturn(failed);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(healthy.getOrderId()), any())).thenReturn(ack);

        relay.publishPending();
        verify(mapper, never()).acknowledgeEvents(eq(1), any());
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(healthy));
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(blocked.get(0).getOrderId()), any()))
                .thenReturn(ack);
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(blocked.get(0)));
        verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED),
                eq(blocked.get(0).getOrderId()), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousFailureKeepsOnlyItsOwnEventPending() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var rows = List.of(order(1, 3), order(2, 3));
        when(mapper.pendingEvents(3, null, null, 256)).thenReturn(rows);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(ack);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(rows.get(0).getOrderId()), any()))
                .thenThrow(new IllegalStateException("Synchronous rejection"));

        new OrderEventRelay(mapper, kafka).publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(rows.get(1)));
        verify(mapper).acknowledgeEvents(2, rows);
    }

    private static SeckillOrder order(int id, int flags) {
        var row = new SeckillOrder();
        row.setOrderId("%04d".formatted(id));
        row.setUserId((long) id);
        row.setEventFlags(flags);
        return row;
    }

    @Test
    @SuppressWarnings("unchecked")
    void emptyScansBackOffAndTheFirstEventRestoresFastPolling() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka);
        var row = order(1, 1);
        when(mapper.pendingEvents(1, null, null, 256)).thenReturn(List.of(), List.of(), List.of(row), List.of());
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
        for (int tick = 0; tick < 6; tick++) {
            relay.publishPending();
        }
        verify(mapper, times(2)).pendingEvents(1, null, null, 256);
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(row));
        relay.publishPending();
        verify(mapper, times(4)).pendingEvents(1, null, null, 256);
    }
}
