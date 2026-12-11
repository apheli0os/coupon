package com.mall.order.consumer;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.util.Arrays;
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
    void durableFetchDefaultsAllowRecordsToCoalesce() throws NoSuchMethodException {
        var listener = SeckillOrderConsumer.class.getMethod("onDurableMessages", List.class).getAnnotation(KafkaListener.class);

        assertEquals(List.of("max.poll.records=${mall.order.kafka.max-poll-records:256}",
                "fetch.min.bytes=${mall.order.kafka.durable-fetch-min-bytes:16384}",
                "fetch.max.wait.ms=${mall.order.kafka.durable-fetch-max-wait-ms:20}"), List.of(listener.properties()));
    }

    @Test
    void eachTopicOnlyAcceptsItsOwnProtocol() {
        var durable = new SeckillOrderMessage();
        durable.setDurableAdmission(true);
        var legacy = new SeckillOrderMessage();
        var rejected = assertThrows(BatchListenerFailedException.class, () -> consumer.onMessages(List.of(durable)));
        assertEquals(0, rejected.getIndex());
        assertEquals(0, assertThrows(BatchListenerFailedException.class, () -> consumer.onDurableMessages(List.of(legacy))).getIndex());
        verifyNoInteractions(orders);
        consumer.onMessages(List.of(legacy));
        consumer.onDurableMessages(List.of(durable));
        verify(orders).createSeckillOrders(List.of(legacy));
        verify(orders).createDurableSeckillOrders(List.of(durable));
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
        doThrow(new IllegalStateException("database unavailable")).when(orders).createDurableSeckillOrders(List.of(durable));
        assertThrows(IllegalStateException.class, () -> consumer.onDurableMessages(List.of(durable)));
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
        doThrow(new SeckillOrderBatchFailure(1, cause)).when(orders).createSeckillOrders(messages);

        var failure = assertThrows(BatchListenerFailedException.class, () -> consumer.onMessages(messages));

        assertEquals(1, failure.getIndex());
        assertSame(cause, failure.getCause());
    }
    @Test
    void durableListenerProcessesThePrefixBeforeAMissingRecord() {
        var durable = new SeckillOrderMessage();
        durable.setDurableAdmission(true);
        var failure = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onDurableMessages(Arrays.asList(durable, durable, null, durable)));

        assertEquals(2, failure.getIndex());
        verify(orders).createDurableSeckillOrders(List.of(durable, durable));
    }

    @Test
    void durableListenerReportsTheEarlierFailureInsideTheValidPrefix() {
        var durable = new SeckillOrderMessage();
        durable.setDurableAdmission(true);
        var legacy = new SeckillOrderMessage();
        var cause = new IllegalStateException("strict insert conflict");
        doThrow(new SeckillOrderBatchFailure(1, cause)).when(orders).createDurableSeckillOrders(List.of(durable, durable));

        var failure = assertThrows(BatchListenerFailedException.class,
                () -> consumer.onDurableMessages(List.of(durable, durable, legacy)));

        assertEquals(1, failure.getIndex());
        assertSame(cause, failure.getCause());
    }

    @Test
    void durableListenerPassesTheWholePollToOrderCreation() {
        var messages = IntStream.range(0, 256).mapToObj(index -> {
            var durable = new SeckillOrderMessage();
            durable.setDurableAdmission(true);
            durable.setOrderId("durable-" + index);
            return durable;
        }).toList();

        consumer.onDurableMessages(messages);

        verify(orders).createDurableSeckillOrders(messages);
    }

}
