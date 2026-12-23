package com.mall.order.service;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.job.MerchantPostingMetrics;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.mock.env.MockEnvironment;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class PaymentCaptureDispatchTest {
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final LocalPaymentTransactions tx = mock(LocalPaymentTransactions.class);

    @Test
    void dedicatedProducerOnlyOverridesLingerAndRetainsIdempotenceAndAcknowledgements() {
        var options = Map.<String, Object>of(ProducerConfig.ACKS_CONFIG, "all", ProducerConfig.LINGER_MS_CONFIG, 1,
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true, ProducerConfig.RETRIES_CONFIG, 7);
        var factory = new DefaultKafkaProducerFactory<String, Object>(options);
        var shared = new KafkaTemplate<>(factory);
        assertSame(shared, PaymentCapturePublisher.publicationTemplate(shared, -1));
        assertThrows(IllegalArgumentException.class, () -> PaymentCapturePublisher.publicationTemplate(shared, -2));
        for (int linger : List.of(0, 1)) {
            var candidate = PaymentCapturePublisher.publicationTemplate(shared, linger);
            try {
                assertNotSame(factory, candidate.getProducerFactory());
                var actual = candidate.getProducerFactory().getConfigurationProperties();
                assertEquals(linger, actual.get(ProducerConfig.LINGER_MS_CONFIG));
                assertEquals("all", actual.get(ProducerConfig.ACKS_CONFIG));
                assertEquals(true, actual.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
                assertEquals(7, actual.get(ProducerConfig.RETRIES_CONFIG));
                assertEquals(1, factory.getConfigurationProperties().get(ProducerConfig.LINGER_MS_CONFIG));
            } finally {
                candidate.destroy();
            }
        }
        factory.destroy();
    }

    @Test
    void metricsNeverReportZeroBacklogOnSamplingFailure() {
        var orders = mock(SeckillOrderMapper.class);
        var mapper = mock(LocalPaymentMapper.class);
        var sample = new MerchantPostingMetrics(orders, mapper, meters);
        when(orders.pendingMerchantPostings()).thenReturn(13L);
        when(mapper.overdueDeliverySeconds()).thenReturn(7L).thenThrow(new IllegalStateException("missing sample"));
        sample.observe();
        var pending = meters.get("mall.order.payment.merchant.pending").gauge();
        var overdue = meters.get("mall.order.payment.delivery.overdue.seconds").gauge();
        assertEquals(13, pending.value());
        assertEquals(7, overdue.value());
        assertThrows(IllegalStateException.class, sample::observe);
        assertEquals(Double.NaN, pending.value());
        assertEquals(Double.NaN, overdue.value());
    }

    @Test
    void onlyMatchingCoordinatesAreGroupedByPhysicalDatabaseInStableOrder() {
        var env = new MockEnvironment();
        env.setActiveProfiles("sharding");
        var consumer = new PaymentCapturedConsumer(tx, env, meters, 16);
        var foreign = new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 1L, "x", new PaymentCapturedMessage(7, "b"));
        consumer.consume(List.of(event(7, "c"), event(8, "a"), event(4, "b"), event(4, "b"), foreign));
        verify(tx).postCapturedBatch(List.of(new Delivery(8, "a")));
        verify(tx).postCapturedBatch(List.of(new Delivery(4, "b"), new Delivery(7, "c")));
        verifyNoMoreInteractions(tx);
        assertEquals(1, meters.get("mall.order.payment.merchant.invalid").counter().count());
        assertEquals(16.0, meters.get("mall.order.payment.merchant.batch.limit").gauge().value());
    }

    @Test
    void isolatesBadRowsAndStillDoesNotAcknowledgeUnresolvedWork() {
        var consumer = new PaymentCapturedConsumer(tx, new MockEnvironment(), meters, 2);
        when(tx.postCapturedBatch(anyList())).thenAnswer(invocation -> {
            List<Delivery> batch = invocation.getArgument(0);
            if (batch.contains(new Delivery(3, "b"))) {
                throw new IllegalStateException("Failed write");
            }
            return batch.size();
        });
        var events = List.of(event(2, "a"), event(3, "b"), event(6, "c"));
        assertThrows(IllegalStateException.class, () -> consumer.consume(events));
        verify(tx).postCapturedBatch(List.of(new Delivery(2, "a")));
        verify(tx).postCapturedBatch(List.of(new Delivery(6, "c")));
        assertEquals(2, meters.get("mall.order.payment.merchant.posted").counter().count());
        assertEquals(1, meters.get("mall.order.payment.merchant.split").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void publisherHandlesBrokerFailureAndShutdownWithoutClaimingPaymentCompletion() {
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var task = new Delivery(6, "ord");
        var message = new PaymentCapturedMessage(6, "ord");
        when(kafka.send(PaymentCapturedMessage.TOPIC, "ord", message))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        var publisher = new PaymentCapturePublisher(kafka, meters);
        try {
            publisher.publish(task);
            verify(kafka, timeout(2000)).send(PaymentCapturedMessage.TOPIC, "ord", message);
        } finally {
            publisher.stop();
        }
        publisher.publish(task);
        assertEquals(1, meters.get("mall.order.payment.dispatch").tag("result", "deferred").counter().count());
        assertEquals(0, meters.get("mall.order.payment.dispatch").tag("result", "acknowledged").counter().count());
    }

    private static ConsumerRecord<String, PaymentCapturedMessage> event(long user, String order) {
        return new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 1L, order, new PaymentCapturedMessage(user, order));
    }
}
