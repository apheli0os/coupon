package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.service.LocalPayments;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
        when(mapper.dueRefundEvents()).thenReturn(List.of(new Delivery(3L, "a"), new Delivery(4L, "b"), new Delivery(5L, "c")));
        var success = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        String topic = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
        when(kafka.send(eq(topic), eq("a"), any())).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("ack missing")))
                .thenReturn(success);
        when(kafka.send(eq(topic), eq("b"), any())).thenReturn(success);
        when(kafka.send(eq(topic), eq("c"), any())).thenThrow(new IllegalStateException("buffer unavailable"));
        var relay = new RefundEventRelay(mapper, kafka);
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
