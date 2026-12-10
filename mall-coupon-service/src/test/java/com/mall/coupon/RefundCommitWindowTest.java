package com.mall.coupon;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RefundCommitWindowTest {
    private static final TopicPartition SOURCE = new TopicPartition("order-refunded-topic", 0);
    private static final RecordMetadata SOURCE_RECORD = new RecordMetadata(SOURCE, 6, 0, 0, 0, 0);
    private static final Map<TopicPartition, OffsetAndMetadata> NEXT = Map.of(SOURCE, new OffsetAndMetadata(7));
    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    @Test
    @SuppressWarnings("unchecked")
    void closingFailedFixtureDisarmsAlreadyWrappedConsumersAndRestoresTheContainer() {
        var properties = new ContainerProperties(SOURCE.topic());
        var listener = mock(MessageListenerContainer.class);
        when(listener.getContainerProperties()).thenReturn(properties);
        when(listener.isRunning()).thenReturn(true);
        var factory = factory();
        Consumer<Object, Object> delegate = mock(Consumer.class);
        Consumer<Object, Object> wrapped;
        try (var window = new CouponRefundKafkaFixture.CommitWindow(SOURCE_RECORD, listener, factory)) {
            wrapped = window.apply(delegate);
            assertTrue(properties.isStopImmediate());
            assertEquals(1, factory.getConsumerFactory().getPostProcessors().size());
        }
        verify(listener).stop();
        assertFalse(properties.isStopImmediate());
        assertTrue(factory.getConsumerFactory().getPostProcessors().isEmpty());
        wrapped.commitSync(NEXT, TIMEOUT);
        verify(delegate).commitSync(NEXT, TIMEOUT);
    }

    @Test
    @SuppressWarnings("unchecked")
    void stopsAtTheSourceCommitAttemptAndRejectsItBeforeBrokerDelegation() throws Exception {
        var listener = mock(MessageListenerContainer.class);
        when(listener.getContainerProperties()).thenReturn(new ContainerProperties(SOURCE.topic()));
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(listener).stop(any(Runnable.class));
        Consumer<Object, Object> delegate = mock(Consumer.class);
        var executor = Executors.newSingleThreadExecutor();
        try (var window = new CouponRefundKafkaFixture.CommitWindow(SOURCE_RECORD, listener, factory())) {
            var wrapped = window.apply(delegate);
            var pending = executor.submit(() -> wrapped.commitSync(NEXT, TIMEOUT));
            window.stopAtAttempt();
            var failure = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
            assertInstanceOf(CommitFailedException.class, failure.getCause());
            org.mockito.Mockito.verifyNoInteractions(delegate);
        } finally {
            executor.shutdownNow();
        }
    }

    private ConcurrentKafkaListenerContainerFactory<Object, Object> factory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(Map.of()));
        return factory;
    }
}
