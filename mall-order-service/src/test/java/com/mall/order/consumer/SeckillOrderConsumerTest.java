package com.mall.order.consumer;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class SeckillOrderConsumerTest {
    private final OrderService orders = mock();
    private final SeckillOrderConsumer consumer = new SeckillOrderConsumer(orders);

    @Test
    void eachTopicOnlyAcceptsItsOwnProtocol() {
        var durable = new SeckillOrderMessage();
        durable.setDurableAdmission(true);
        var legacy = new SeckillOrderMessage();
        var rejected = assertThrows(BatchListenerFailedException.class, () -> consumer.onMessages(List.of(durable)));
        assertEquals(0, rejected.getIndex());
        assertThrows(IllegalArgumentException.class, () -> consumer.onDurableMessage(legacy));
        verifyNoInteractions(orders);
        consumer.onMessages(List.of(legacy));
        consumer.onDurableMessage(durable);
        verify(orders).createSeckillOrders(List.of(legacy));
        verify(orders).createSeckillOrder(durable);
    }

    @Test
    void passesTheFullConfiguredPollToOrderCreationInOneBatch() {
        List<SeckillOrderMessage> messages = IntStream.range(0, 256).mapToObj(index -> {
            var message = new SeckillOrderMessage();
            message.setOrderId("order-" + index);
            return message;
        }).toList();

        consumer.onMessages(messages);

        verify(orders).createSeckillOrders(messages);
    }

    @Test
    void databaseErrorReachesTheKafkaErrorHandler() {
        var durable = new SeckillOrderMessage();
        durable.setOrderId("original");
        durable.setDurableAdmission(true);
        doThrow(new IllegalStateException("database unavailable")).when(orders).createSeckillOrder(durable);
        assertThrows(IllegalStateException.class, () -> consumer.onDurableMessage(durable));
    }

    @Test
    void processesTheValidPrefixBeforeReportingAnInvalidRecord() {
        var valid = new SeckillOrderMessage();
        var invalid = new SeckillOrderMessage();
        invalid.setDurableAdmission(true);
        var failure = assertThrows(BatchListenerFailedException.class, () -> consumer.onMessages(List.of(valid, invalid)));

        assertEquals(1, failure.getIndex());
        verify(orders).createSeckillOrders(List.of(valid));
    }

    @Test
    void translatesConflictWithItsOriginalIndexAndCause() {
        var messages = List.of(new SeckillOrderMessage(), new SeckillOrderMessage());
        var cause = new IllegalStateException("order conflict");
        doThrow(new com.mall.order.service.SeckillOrderBatchFailure(1, cause)).when(orders).createSeckillOrders(messages);

        var failure = assertThrows(BatchListenerFailedException.class, () -> consumer.onMessages(messages));

        assertEquals(1, failure.getIndex());
        assertSame(cause, failure.getCause());
    }
}
