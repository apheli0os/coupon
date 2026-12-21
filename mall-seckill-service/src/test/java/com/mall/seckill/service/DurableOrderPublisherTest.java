package com.mall.seckill.service;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DurableOrderPublisherTest {
    private final KafkaTemplate<String, Object> kafka = mock();
    private final AdmissionMapper admissions = mock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final DurableOrderPublisher publisher = new DurableOrderPublisher(kafka, admissions, registry, 1);
    private final String topic = CommonConstant.MQ_TOPIC_DURABLE_ORDER;

    @AfterEach
    void shutdown() {
        publisher.destroy();
        registry.close();
    }

    @Test
    void saturatedQueueDropsTheExcessBatchWithoutBlockingTheCaller() throws InterruptedException {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        when(kafka.send(eq(topic), eq("running"), any())).thenAnswer(call -> {
            assertTrue(Thread.currentThread().isDaemon());
            entered.countDown();
            assertTrue(resume.await(5, TimeUnit.SECONDS));
            return CompletableFuture.completedFuture(null);
        });
        when(kafka.send(eq(topic), eq("queued"), any())).thenReturn(CompletableFuture.completedFuture(null));
        try {
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> publisher.publishCommitted(List.of(message("running"))));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                publisher.publishCommitted(List.of(message("queued")));
                publisher.publishCommitted(List.of(message("dropped")));
            });
        } finally {
            resume.countDown();
        }
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(kafka).send(eq(topic), eq("queued"), any()));
        verify(kafka, never()).send(eq(topic), eq("dropped"), any());
        assertEquals(1, registry.get("mall.seckill.admission.deferred").tag("stage", "publisher").counter().count());
        verifyNoInteractions(admissions);
    }

    @Test
    void failedLeaseCanExpediteWhileTheImmediatePublisherIsSaturated() throws InterruptedException {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        when(kafka.send(eq(topic), eq("blocked"), any())).thenAnswer(call -> {
            entered.countDown();
            resume.await(10, TimeUnit.SECONDS);
            return CompletableFuture.completedFuture(null);
        });
        when(kafka.send(eq(topic), eq("queued"), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send(eq(topic), eq("leased"), any())).thenThrow(new IllegalStateException("broker unavailable"));
        try {
            publisher.publishCommitted(List.of(message("blocked")));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            publisher.publishCommitted(List.of(message("queued")));
            assertFalse(publisher.publishBatch(List.of(message("leased"), message("suffix"))));
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    verify(admissions).expediteRetry(List.of("leased", "suffix")));
        } finally {
            resume.countDown();
        }
    }

    @Test
    void synchronousFailureStopsTheRetryBatchAndExpeditesTheFailedSuffix() {
        when(kafka.send(eq(topic), eq("sent"), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send(eq(topic), eq("failed"), any())).thenThrow(new IllegalStateException("metadata unavailable"));

        assertFalse(publisher.publishBatch(List.of(message("sent"), message("failed"), message("unsent"))));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(admissions).expediteRetry(List.of("failed", "unsent")));
        verify(kafka, times(2)).send(eq(topic), any(), any());
    }

    @Test
    void asynchronousFailureExpeditesOnlyTheFailedOrder() {
        var send = new CompletableFuture<SendResult<String, Object>>();
        var entered = new CountDownLatch(1);
        when(kafka.send(eq(topic), eq("failed"), any())).thenAnswer(call -> {
            entered.countDown();
            return send;
        });
        when(kafka.send(eq(topic), eq("next"), any())).thenReturn(CompletableFuture.completedFuture(null));
        publisher.publishCommitted(List.of(message("failed"), message("next")));
        await().atMost(Duration.ofSeconds(5)).until(() -> entered.getCount() == 0);
        send.completeExceptionally(new IllegalStateException("broker rejected the record"));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(admissions).expediteRetry(List.of("failed")));
        verify(kafka).send(eq(topic), eq("next"), any());
    }

    @Test
    void committedSnapshotCopiesAllFieldsAndIsolatedPublisherTimestamp() {
        var original = message("copy");
        original.setUserId(2L);
        original.setActivityId(3L);
        original.setProductCode("sku");
        original.setProductName("Item");
        original.setSeckillPrice(BigDecimal.TEN);
        original.setQuantity(1);
        original.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        original.setCreateTime(LocalDateTime.now());
        original.setProducerSendMillis(7L);
        original.setReservationTracked(false);
        original.setDurableAdmission(true);
        original.setMerchantId(4L);
        var snapshot = DurableOrderPublisher.snapshot(original, 4L);
        assertEquals(original, snapshot);
        assertNotSame(original, snapshot);
        original.setOrderId("caller-change");
        original.setMerchantId(5L);
        when(kafka.send(topic, "copy", snapshot)).thenReturn(CompletableFuture.completedFuture(null));

        assertTrue(publisher.publishBatch(List.of(snapshot)));
        verify(kafka).send(topic, "copy", snapshot);
        assertEquals(4L, snapshot.getMerchantId());
        assertNotNull(snapshot.getProducerSendMillis());
        assertEquals(7L, original.getProducerSendMillis());
    }

    private static SeckillOrderMessage message(String id) {
        var message = new SeckillOrderMessage();
        message.setOrderId(id);
        return message;
    }
}
