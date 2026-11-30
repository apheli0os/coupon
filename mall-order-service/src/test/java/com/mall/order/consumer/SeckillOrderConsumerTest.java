package com.mall.order.consumer;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.service.OrderService;
import org.junit.jupiter.api.Test;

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
        assertThrows(IllegalArgumentException.class, () -> consumer.onMessage(durable));
        assertThrows(IllegalArgumentException.class, () -> consumer.onDurableMessage(legacy));
        verifyNoInteractions(orders);
        consumer.onMessage(legacy);
        consumer.onDurableMessage(durable);
        verify(orders).createSeckillOrder(legacy);
        verify(orders).createSeckillOrder(durable);
    }

    @Test
    void databaseErrorReachesTheKafkaErrorHandler() {
        var durable = new SeckillOrderMessage();
        durable.setOrderId("original");
        durable.setDurableAdmission(true);
        doThrow(new IllegalStateException("database unavailable")).when(orders).createSeckillOrder(durable);
        assertThrows(IllegalStateException.class, () -> consumer.onDurableMessage(durable));
    }
}
