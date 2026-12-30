package com.mall.coupon.service.impl;

import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.mall.coupon.service.impl.CouponLocalDispatch.METER_PREFIX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponLocalDispatchTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueMetrics metrics = new CouponIssueMetrics(registry);
    private final CouponIssueDelivery delivery = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final CouponTemplateBuckets buckets = mock();

    @AfterEach
    void cleanUp() {
        UserContext.clear();
        registry.close();
    }

    @Test
    void committedReceiptReturnsWhileWorkerIsBusyAndOverflowUsesTheSameKafkaClaimKey() throws Exception {
        var ledger = mock(CouponIssueLedger.class);
        KafkaTemplate<String, Object> kafka = mock();
        var batcher = new CouponIssueBatcher(ledger, metrics, 32, 128, 2000);
        var requests = new CouponIssueRequests(ledger, snapshots, metrics, mock(BusinessMetrics.class), kafka, batcher);
        var first = accepted(1, 44, 31, "A");
        var second = accepted(2, 44, 31, "B");
        var overflow = accepted(3, 44, 31, "C");
        var firstMessage = decode(first);
        var secondMessage = decode(second);
        var secondProcessed = new CountDownLatch(1);
        doAnswer(invocation -> {
            secondProcessed.countDown();
            return null;
        }).when(delivery).consume(List.of(secondMessage), true);
        var overflowMessage = decode(overflow);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        block(firstMessage, entered, release);
        when(ledger.accept(44, 31, "A")).thenReturn(first, new Acceptance(first.issue(), false));
        when(ledger.accept(44, 31, "B")).thenReturn(second);
        when(ledger.accept(44, 31, "C")).thenReturn(overflow);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "3", overflowMessage))
                .thenReturn(CompletableFuture.completedFuture(null));

        var dispatch = started(1, 1, 2);
        try {
            requests.configureLocalDispatch(dispatch);
            UserContext.set(31L);
            assertEquals(first.issue().receipt(), requests.accept(44, "A"));
            await(entered);
            assertEquals(first.issue().receipt(), requests.accept(44, "A"));
            assertEquals(second.issue().receipt(), requests.accept(44, "B"));
            assertEquals(1.0, gauge("depth"));
            assertEquals(1.0, gauge("active"));
            assertTrue(gauge("oldest.seconds") > 0);
            verifyNoInteractions(kafka);
            assertEquals(overflow.issue().receipt(), requests.accept(44, "C"));
            verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "3", overflowMessage);
            assertEquals(1.0, count("fallbacks", "reason", "full"));
            release.countDown();
            await(secondProcessed);
        } finally {
            release.countDown();
            dispatch.close();
        }
        assertEquals(0.0, gauge("depth"));
        assertEquals(0.0, gauge("active"));
        assertEquals(0.0, gauge("oldest.seconds"));
        verify(delivery).consume(List.of(firstMessage), true);
        verify(delivery, never()).consume(List.of(overflowMessage), true);
        verify(kafka, never()).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "2", secondMessage);
    }

    @Test
    void workerTakesBoundedBatchesAndContinuesAfterDecodeAndDeliveryFailures() throws Exception {
        var first = accepted(1, 44, 31, "A");
        var malformed = accepted(2, 44, 31, "B");
        var prepared = mock(Acceptance.class);
        var preparedRow = accepted(3, 44, 31, "C").issue();
        var preparedMessage = new CouponClaimMessage();
        when(prepared.issue()).thenReturn(preparedRow);
        when(prepared.takeCreated()).thenReturn(preparedMessage);
        var sameBatch = accepted(4, 44, 31, "D");
        var sameBatchMessage = decode(sameBatch);
        var last = accepted(5, 44, 31, "E");
        var firstMessage = decode(first);
        var lastMessage = decode(last);
        when(snapshots.decode(malformed.issue())).thenThrow(new IllegalStateException("unreadable snapshot"));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var processed = new CountDownLatch(1);
        block(firstMessage, entered, release);
        doThrow(new IllegalStateException("delivery deferred")).when(delivery).consume(List.of(preparedMessage, sameBatchMessage), true);
        doAnswer(invocation -> {
            processed.countDown();
            return null;
        }).when(delivery).consume(List.of(lastMessage), true);

        var dispatch = started(1, 4, 3);
        try {
            assertTrue(dispatch.offer(first, CouponLocalDispatchTest::unexpectedKafka));
            await(entered);
            assertTrue(dispatch.offer(malformed, CouponLocalDispatchTest::unexpectedKafka));
            assertTrue(dispatch.offer(prepared, CouponLocalDispatchTest::unexpectedKafka));
            assertTrue(dispatch.offer(sameBatch, CouponLocalDispatchTest::unexpectedKafka));
            assertTrue(dispatch.offer(last, CouponLocalDispatchTest::unexpectedKafka));
            release.countDown();
            await(processed);
        } finally {
            release.countDown();
            dispatch.close();
        }
        verify(delivery).consume(List.of(preparedMessage, sameBatchMessage), true);
        verify(snapshots, never()).decode(preparedRow);
        assertEquals(1.0, count("failures", "stage", "decode"));
        assertEquals(2.0, count("failures", "stage", "delivery"));
        var batches = registry.get(METER_PREFIX + "batch").summary();
        assertEquals(3, batches.count());
        assertEquals(4.0, batches.totalAmount());
    }

    @Test
    void anUndecodableDispatchStaysWithRecoveryAndSkipsTheDeliveryCall() throws Exception {
        var malformed = accepted(1, 44, 31, "A");
        var checked = new CountDownLatch(1);
        when(snapshots.decode(malformed.issue())).thenAnswer(invocation -> {
            checked.countDown();
            throw new IllegalStateException("unreadable snapshot");
        });

        var dispatch = started(1, 1, 1);
        try {
            assertTrue(dispatch.offer(malformed, CouponLocalDispatchTest::unexpectedKafka));
            await(checked);
        } finally {
            dispatch.close();
        }
        verifyNoInteractions(delivery);
        assertEquals(1.0, count("failures", "stage", "decode"));
        assertEquals(0, registry.get(METER_PREFIX + "batch").summary().count());
    }

    @Test
    void adjacentMillisecondTemplatesDoNotAllHashToTheSameQueue() {
        var local = dispatch(4, 2, 2);
        try {
            long base = 700_000_000_000L << 22;
            var slots = new java.util.HashSet<Integer>();
            for (int i = 0; i < 4; i++) {
                long id = base + ((long) i << 22);
                slots.add(local.workerIndex(accepted(i + 1, id, 7, "test").issue()));
            }
            assertEquals(4, slots.size());
        } finally {
            local.close();
        }
    }

    @Test
    void stableTemplateBucketRoutingLetsAnotherWorkerRunWithoutWaiting() throws Exception {
        when(buckets.bucketOf(anyLong())).thenAnswer(call -> Math.floorMod(call.<Long>getArgument(0), 2));
        var first = accepted(1, 44, 30, "A");
        var sameLane = accepted(2, 44, 32, "B");
        var otherBucket = accepted(3, 44, 31, "C");
        var otherTemplate = accepted(4, 45, 30, "D");
        var firstMessage = decode(first);
        var otherMessage = decode(otherBucket);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var independent = new CountDownLatch(1);
        block(firstMessage, entered, release);
        doAnswer(invocation -> {
            independent.countDown();
            return null;
        }).when(delivery).consume(List.of(otherMessage), true);

        var dispatch = started(2, 2, 2);
        try {
            assertEquals(dispatch.workerIndex(first.issue()), dispatch.workerIndex(sameLane.issue()));
            assertNotEquals(dispatch.workerIndex(first.issue()), dispatch.workerIndex(otherBucket.issue()));
            assertNotEquals(dispatch.workerIndex(first.issue()), dispatch.workerIndex(otherTemplate.issue()));
            assertTrue(dispatch.offer(first, CouponLocalDispatchTest::unexpectedKafka));
            await(entered);
            assertTrue(dispatch.offer(otherBucket, CouponLocalDispatchTest::unexpectedKafka));
            await(independent);
            assertEquals(1, release.getCount());
        } finally {
            release.countDown();
            dispatch.close();
        }
    }

    @Test
    void closingRedirectsQueuedClaimsAndRejectsNewLocalOffers() throws Exception {
        var first = accepted(1, 44, 31, "A");
        var failingHandoff = accepted(2, 44, 31, "B");
        var queued = accepted(3, 44, 31, "C");
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var forwarded = new CompletableFuture<Acceptance>();
        block(decode(first), held, release);

        var dispatch = started(1, 2, 2);
        try {
            assertTrue(dispatch.offer(first, CouponLocalDispatchTest::unexpectedKafka));
            await(held);
            assertTrue(dispatch.offer(failingHandoff, decision -> {
                throw new IllegalStateException("Kafka unavailable");
            }));
            assertTrue(dispatch.offer(queued, forwarded::complete));
            dispatch.stopAccepting();
            assertFalse(dispatch.offer(accepted(4, 44, 31, "D"), CouponLocalDispatchTest::unexpectedKafka));
        } finally {
            release.countDown();
            dispatch.close();
        }
        assertEquals(queued, forwarded.get(5, TimeUnit.SECONDS));
        assertEquals(3.0, count("fallbacks", "reason", "stopping"));
        assertEquals(1.0, count("failures", "stage", "shutdown"));
    }

    @Test
    void interruptedShutdownLeavesUnsentClaimsForDurableRecovery() throws Exception {
        var first = accepted(1, 44, 31, "A");
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        block(decode(first), held, release);
        var dispatch = started(1, 1, 1);
        var queued = accepted(2, 44, 31, "B");
        try {
            assertTrue(dispatch.offer(first, CouponLocalDispatchTest::unexpectedKafka));
            await(held);
            assertTrue(dispatch.offer(queued, CouponLocalDispatchTest::unexpectedKafka));
            Thread.currentThread().interrupt();
            dispatch.close();
            assertTrue(Thread.interrupted());
            assertEquals(1.0, count("failures", "stage", "shutdown"));
            assertEquals(0.0, gauge("depth"));
        } finally {
            Thread.interrupted();
            release.countDown();
            dispatch.close();
        }
    }

    @Test
    void invalidBoundsAreRejectedDuringBeanCreation() {
        for (int[] bounds : new int[][]{{0, 1, 1}, {33, 1, 1}, {1, 0, 1}, {1, 4097, 1}, {1, 1, 0}, {1, 1, 257}}) {
            assertThrows(IllegalArgumentException.class, () -> dispatch(bounds[0], bounds[1], bounds[2]));
        }
    }

    private CouponLocalDispatch started(int workers, int capacity, int size) {
        var dispatch = dispatch(workers, capacity, size);
        dispatch.start();
        return dispatch;
    }

    private CouponLocalDispatch dispatch(int workers, int capacity, int size) {
        return new CouponLocalDispatch(delivery, snapshots, buckets, metrics, registry, workers, capacity, size);
    }

    private static Acceptance accepted(long id, long template, long user, String key) {
        return new Acceptance(new CouponIssue(id, template, user, null, key, 1, "{}", "issued", 0, false), true);
    }

    private CouponClaimMessage decode(Acceptance decision) {
        var row = decision.issue();
        var message = new CouponClaimMessage();
        message.setId(row.claimId());
        message.setUserId(row.userId());
        message.setTemplateId(row.templateId());
        when(snapshots.decode(row)).thenReturn(message);
        return message;
    }

    private void block(CouponClaimMessage message, CountDownLatch entered, CountDownLatch release) {
        doAnswer(invocation -> {
            assertNull(UserContext.get());
            entered.countDown();
            try {
                await(release);
            } catch (InterruptedException stopping) {
                Thread.currentThread().interrupt();
            }
            return null;
        }).when(delivery).consume(List.of(message), true);
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(5, TimeUnit.SECONDS));
    }

    private static void unexpectedKafka(Acceptance decision) {
        throw new AssertionError("Unexpected Kafka fallback for " + decision.issue().claimId());
    }

    private double gauge(String suffix) {
        return registry.get(METER_PREFIX + suffix).gauge().value();
    }

    private double count(String suffix, String tag, String value) {
        return registry.get(METER_PREFIX + suffix).tag(tag, value).counter().count();
    }
}
