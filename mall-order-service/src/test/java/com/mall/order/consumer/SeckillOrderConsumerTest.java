package com.mall.order.consumer;

import com.mall.common.R;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import org.junit.jupiter.api.Test;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mock.env.MockPropertySource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SeckillOrderConsumerTest {
    private final OrderService orders = mock();
    private final AdmissionFeignClient admissions = mock();
    private final SeckillOrderConsumer consumer = new SeckillOrderConsumer(orders, admissions, new MockEnvironment());

    @Test
    void shardedRedeliveryChecksTheAuthoritativeOwnerBeforeRoutingToAnotherDatabase() {
        var env = new MockEnvironment();
        env.setActiveProfiles("ha", "sharding");
        var sharded = new SeckillOrderConsumer(orders, admissions, env);
        var message = new SeckillOrderMessage();
        message.setDurableAdmission(true);
        message.setOrderId("same-id");
        message.setActivityId(10L);
        message.setUserId(1L);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        var wrong = message.copy();
        wrong.setUserId(5L);
        when(admissions.owners(List.of("same-id"))).thenReturn(R.ok(List.of(new AdmissionOwner("same-id", 1, 10))));
        sharded.onDurableMessages(List.of(message));
        verify(orders).createDurableSeckillOrders(List.of(message));
        assertEquals(0, assertThrows(BatchListenerFailedException.class,
                () -> sharded.onDurableMessages(List.of(wrong))).getIndex());
        when(admissions.owners(List.of("same-id"))).thenReturn(null);
        assertThrows(IllegalStateException.class, () -> sharded.onDurableMessages(List.of(message)));
        org.mockito.Mockito.verifyNoMoreInteractions(orders);
    }

    @Test
    void durableFetchDefaultsAllowRecordsToCoalesce() throws NoSuchMethodException {
        var listener = SeckillOrderConsumer.class.getMethod("onDurableMessages", List.class).getAnnotation(KafkaListener.class);

        var environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MockPropertySource().withProperty("mall.order.kafka.max-poll-records", 128));
        var resolved = new Properties();
        for (String property : listener.properties()) {
            String[] entry = environment.resolveRequiredPlaceholders(property).split("=", 2);
            resolved.setProperty(entry[0], entry[1]);
        }
        assertEquals("128", resolved.getProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
        assertEquals("16384", resolved.getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
        assertEquals("20", resolved.getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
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

    @Test
    void configuresOptionalIsolatedFetchLongPollPropertiesWithValidation() {
        var consumer = new SeckillOrderConsumer(mock(OrderService.class), mock(AdmissionFeignClient.class),
                new MockEnvironment());
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                new String[]{"max.poll.records=32"}, consumer.isolatedFetchProperties());
        consumer.configureIsolatedFetch(2000);
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                new String[]{"max.poll.records=32", "fetch.min.bytes=1", "fetch.max.wait.ms=2000"},
                consumer.isolatedFetchProperties());
        consumer.configureIsolatedFetch(0);
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                new String[]{"max.poll.records=32"}, consumer.isolatedFetchProperties());
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> consumer.configureIsolatedFetch(-1));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> consumer.configureIsolatedFetch(2501));
    }

}
