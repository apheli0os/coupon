package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

class OrderEventRelayTest {

    @Test
    @SuppressWarnings("unchecked")
    void oneIndexedWindowHandlesIdlePollsNewEventsAndExplicitWakes() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 512, 32);
        var created = order(12, 1);
        var paid = order(13, 2);
        when(mapper.pendingEventWindow(512)).thenReturn(List.of(), List.of(), List.of(created), List.of(), List.of(paid));
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
        relay.poll();
        relay.poll();
        verify(kafka, never()).send(any(String.class), any(String.class), any());
        relay.poll();
        verify(mapper).acknowledgeEvents(1, List.of(created));
        relay.poll();
        relay.publishPending();
        verify(mapper).acknowledgeEvents(2, List.of(paid));
        verify(mapper, times(5)).pendingEventWindow(512);
        verify(mapper, never()).pendingEvents(org.mockito.ArgumentMatchers.anyInt(), any(), any(), eq(512));
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesUnconfirmedEventsWithoutClearingANewPayment() {
        SeckillOrderMapper mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 512, 32);
        var row = new SeckillOrder();
        row.setOrderId("42");
        row.setUserId(7L);
        row.setCouponId(99L);
        row.setPayTime(LocalDateTime.of(2026, 1, 1, 1, 0));
        row.setEventFlags(3);
        when(mapper.pendingEventWindow(512)).thenReturn(List.of(row));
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
        var relay = new OrderEventRelay(mapper, kafka, 2, 32);
        var blocked = List.of(order(1, 1), order(2, 1));
        var healthy = List.of(order(3, 1), order(4, 1));
        when(mapper.pendingEventWindow(2)).thenReturn(blocked);
        when(mapper.pendingEvents(1, null, null, 2)).thenReturn(blocked, List.of(blocked.get(0)));
        when(mapper.lastPendingOrder(1)).thenReturn(healthy.get(1).getOrderId());
        when(mapper.pendingEvents(1, blocked.get(1).getOrderId(), healthy.get(1).getOrderId(), 2))
                .thenReturn(healthy);
        var unavailable = new IllegalStateException("Partition unavailable");
        unavailable.setStackTrace(new StackTraceElement[0]);
        var failed = CompletableFuture.<SendResult<String, Object>>failedFuture(unavailable);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), any(String.class), any())).thenReturn(failed);
        for (var row : healthy) {
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(row.getOrderId()), any())).thenReturn(ack);
        }

        relay.publishPending();
        verify(mapper).pendingEvents(1, null, null, 2);
        verify(mapper).acknowledgeEvents(1, healthy);
        verify(mapper, never()).acknowledgeEvents(1, blocked);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(blocked.get(0).getOrderId()), any()))
                .thenReturn(ack);
        relay.publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(blocked.get(0)));
        verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED),
                eq(blocked.get(0).getOrderId()), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void drainsSeveralPagesPerTickAndVisitsOtherFlagsBeforeReturningToCreated() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, 1, 2);
        var first = order(1, 1);
        var second = order(2, 1);
        var third = order(3, 1);
        var paid = order(4, 2);
        var cancelled = order(5, 4);
        String through = third.getOrderId();
        when(mapper.pendingEventWindow(1)).thenReturn(List.of(first));
        when(mapper.pendingEvents(1, null, null, 1)).thenReturn(List.of(first), List.of());
        when(mapper.lastPendingOrder(1)).thenReturn(through);
        when(mapper.pendingEvents(1, first.getOrderId(), through, 1)).thenReturn(List.of(second));
        when(mapper.pendingEvents(1, second.getOrderId(), through, 1)).thenReturn(List.of(third));
        when(mapper.pendingEvents(2, null, null, 1)).thenReturn(List.of(paid), List.of());
        when(mapper.pendingEvents(4, null, null, 1)).thenReturn(List.of(cancelled), List.of());
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));

        relay.publishPending();

        var order = inOrder(mapper);
        order.verify(mapper).acknowledgeEvents(1, List.of(first));
        order.verify(mapper).acknowledgeEvents(2, List.of(paid));
        order.verify(mapper).acknowledgeEvents(4, List.of(cancelled));
        order.verify(mapper).acknowledgeEvents(1, List.of(second));
        verify(mapper, never()).pendingEvents(1, second.getOrderId(), through, 1);

        relay.publishPending();

        verify(mapper).acknowledgeEvents(1, List.of(third));
    }

    @Test
    @SuppressWarnings("unchecked")
    void keysProjectionEventsByActivityAndPaymentsByOrder() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var createdAndPaid = order(1, 3);
        createdAndPaid.setActivityId(81L);
        var cancelled = order(2, 4);
        cancelled.setActivityId(81L);
        cancelled.setStockBucket(-1);
        when(mapper.pendingEventWindow(512)).thenReturn(List.of(createdAndPaid, cancelled));
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));

        new OrderEventRelay(mapper, kafka, 512, 32).publishPending();

        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("81"), any());
        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_DURABLE_CANCEL), eq("81"), any());
        verify(kafka).send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq(createdAndPaid.getOrderId()), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousFailureKeepsOnlyItsOwnEventPending() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var rows = List.of(order(1, 3), order(2, 3));
        when(mapper.pendingEventWindow(512)).thenReturn(rows);
        var ack = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
        when(kafka.send(any(String.class), any(String.class), any())).thenReturn(ack);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq(rows.get(0).getOrderId()), any()))
                .thenThrow(new IllegalStateException("Synchronous rejection"));

        new OrderEventRelay(mapper, kafka, 512, 32).publishPending();
        verify(mapper).acknowledgeEvents(1, List.of(rows.get(1)));
        verify(mapper).acknowledgeEvents(2, rows);
    }

    @Test
    @SuppressWarnings("unchecked")
    void acknowledgesMultipleEventFlagsInOneTransactionPerRound() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var commits = new java.util.concurrent.atomic.AtomicInteger();
        org.springframework.transaction.support.TransactionOperations transactions =
                new org.springframework.transaction.support.TransactionOperations() {
                    @Override
                    public <T> T execute(org.springframework.transaction.support.TransactionCallback<T> action) {
                        commits.incrementAndGet();
                        return action.doInTransaction(null);
                    }
                };
        var created = order(1, 1);
        var paid = order(2, 2);
        var both = order(3, 3);
        when(mapper.pendingEventWindow(512)).thenReturn(List.of(created, paid, both));
        when(mapper.lockAcknowledgeableEvents(1, List.of(created))).thenReturn(List.of(created));
        when(mapper.lockAcknowledgeableEvents(2, List.of(paid))).thenReturn(List.of(paid));
        when(mapper.lockAcknowledgeableEvents(1, List.of(both))).thenReturn(List.of());
        when(mapper.lockAcknowledgeableEvents(2, List.of(both))).thenReturn(List.of(both));
        when(kafka.send(any(String.class), any(String.class), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        new OrderEventRelay(mapper, kafka, transactions, 512, 32).publishPending();

        assertEquals(1, commits.get());
        verify(mapper).acknowledgeEvents(1, List.of(created));
        verify(mapper).acknowledgeEvents(2, List.of(paid));
        verify(mapper, never()).acknowledgeEvents(1, List.of(both));
        verify(mapper).acknowledgeEvents(2, List.of(both));
    }

    @Test
    void delayedWakeCoalescesBurstsSuppressesPollAndExposesDelayGauge() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock();
        assertThrows(IllegalArgumentException.class,
                () -> new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32, -1L));

        var sweeps = new AtomicInteger();
        when(mapper.pendingEventWindow(512)).thenAnswer(invocation -> {
            sweeps.incrementAndGet();
            return List.of();
        });

        var scheduledTasks = new ArrayList<Runnable>();
        var scheduledDelays = new ArrayList<Long>();
        var scheduler = mock(ScheduledExecutorService.class);
        when(scheduler.isShutdown()).thenReturn(false);
        when(scheduler.schedule(org.mockito.ArgumentMatchers.any(Runnable.class),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(TimeUnit.MILLISECONDS)))
                .thenAnswer(invocation -> {
                    scheduledTasks.add(invocation.getArgument(0));
                    scheduledDelays.add(invocation.getArgument(1));
                    return null;
                });

        var registry = new SimpleMeterRegistry();
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32, true, 100L, scheduler);
        try {
            relay.bindMeters(registry);
            assertEquals(100.0, registry.get("mall.order.outbox.wake_delay_ms").gauge().value());
            for (int i = 0; i < 8; i++) {
                relay.wake();
            }
            assertEquals(1, scheduledTasks.size());
            assertEquals(List.of(100L), scheduledDelays);

            relay.poll();
            assertEquals(0, sweeps.get());

            scheduledTasks.remove(0).run();
            assertEquals(1, sweeps.get());

            relay.poll();
            assertEquals(2, sweeps.get());

            relay.wake();
            assertEquals(1, scheduledTasks.size());
            scheduledTasks.remove(0).run();
            assertEquals(3, sweeps.get());

            when(scheduler.schedule(org.mockito.ArgumentMatchers.any(Runnable.class),
                    org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(TimeUnit.MILLISECONDS)))
                    .thenThrow(new OutOfMemoryError("thread limit"));
            assertThrows(OutOfMemoryError.class, relay::wake);
            relay.poll();
            assertEquals(4, sweeps.get());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void mixedAcknowledgmentsPreserveConcurrentBitsAndSkipBusyOrAlreadyClearedOwners() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32);
        var registry = new SimpleMeterRegistry();
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment()
                .withProperty("mall.order.outbox-combined-ack", "true"));
        relay.bindMeters(registry);
        try {
            when(mapper.pendingEventWindow(512)).thenReturn(List.of(order(1, 1), order(2, 2), order(3, 3), order(4, 5)));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            var foreign = order(2, 2);
            foreign.setUserId(99L);
            when(mapper.lockPendingEventOwners(any())).thenReturn(List.of(order(1, 3), foreign, order(3, 3), order(4, 4)));
            when(mapper.acknowledgeEventMasks(any())).thenReturn(3);
            relay.publishPending();
            verify(mapper).acknowledgeEventMasks(List.of(
                    new SeckillOrderMapper.EventAck("0001", 1, 1),
                    new SeckillOrderMapper.EventAck("0003", 3, 3),
                    new SeckillOrderMapper.EventAck("0004", 4, 4)));
            assertEquals(1, registry.get("mall.order.outbox.combined.rounds").functionCounter().count());
            assertEquals(6, registry.get("mall.order.outbox.combined.groups").functionCounter().count());
            assertEquals(3, registry.get("mall.order.outbox.combined.rows").functionCounter().count());
            assertEquals(1, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(3, registry.get("mall.order.outbox.ack.rows").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void acknowledgmentCountersTrackOnlyCommittedDatabaseUpdates() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var txManager = mock(PlatformTransactionManager.class);
        var relay = new OrderEventRelay(mapper, kafka, new TransactionTemplate(txManager), 512, 32);
        var registry = new SimpleMeterRegistry();
        relay.bindMeters(registry);
        try {
            var created = List.of(order(1, 1), order(2, 1));
            var paid = List.of(order(3, 2));
            var missed = List.of(order(4, 1));
            var failing = List.of(order(5, 1));
            when(mapper.pendingEventWindow(512)).thenReturn(
                    List.of(created.get(0), created.get(1), paid.get(0)),
                    missed,
                    failing);
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            var committed = new SimpleTransactionStatus();
            var zeroHit = new SimpleTransactionStatus();
            var commitFailed = new SimpleTransactionStatus();
            when(txManager.getTransaction(any())).thenReturn(committed, zeroHit, commitFailed);
            when(mapper.lockAcknowledgeableEvents(1, created)).thenReturn(created);
            when(mapper.lockAcknowledgeableEvents(2, paid)).thenReturn(paid);
            when(mapper.acknowledgeEvents(1, created)).thenReturn(1);
            when(mapper.acknowledgeEvents(2, paid)).thenReturn(1);
            relay.publishPending();
            assertEquals(1.0, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(2.0, registry.get("mall.order.outbox.ack.rows").functionCounter().count());

            when(mapper.lockAcknowledgeableEvents(1, missed)).thenReturn(missed);
            when(mapper.acknowledgeEvents(1, missed)).thenReturn(0);
            relay.publishPending();
            assertEquals(1.0, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(2.0, registry.get("mall.order.outbox.ack.rows").functionCounter().count());

            when(mapper.lockAcknowledgeableEvents(1, failing)).thenReturn(failing);
            when(mapper.acknowledgeEvents(1, failing)).thenReturn(1);
            doThrow(new IllegalStateException("commit lost")).when(txManager).commit(commitFailed);
            assertThrows(IllegalStateException.class, relay::publishPending);
            assertEquals(1.0, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(2.0, registry.get("mall.order.outbox.ack.rows").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void combinedEmptyOrFailedAcknowledgmentsDoNotIncrementAckCounters() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32);
        var registry = new SimpleMeterRegistry();
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment()
                .withProperty("mall.order.outbox-combined-ack", "true"));
        relay.bindMeters(registry);
        try {
            when(mapper.pendingEventWindow(512)).thenReturn(List.of(order(1, 1), order(2, 2)));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            when(mapper.lockPendingEventOwners(any())).thenReturn(List.of());
            relay.publishPending();
            assertEquals(0.0, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.ack.rows").functionCounter().count());

            when(mapper.lockPendingEventOwners(any())).thenReturn(List.of(order(1, 1), order(2, 2)));
            when(mapper.acknowledgeEventMasks(any())).thenReturn(1);
            assertThrows(IllegalStateException.class, relay::publishPending);
            assertEquals(0.0, registry.get("mall.order.outbox.ack.batches").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.ack.rows").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void partialKafkaConfirmationOnlyClearsDeliveredBitsAndPartialSqlWritesAreRetried() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32);
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment()
                .withProperty("mall.order.outbox-combined-ack", "true"));
        try {
            when(mapper.pendingEventWindow(512)).thenReturn(List.of(order(1, 2), order(2, 3)));
            when(mapper.pendingEvents(2, null, null, 512)).thenReturn(List.of(order(1, 2)));
            when(mapper.pendingEvents(3, null, null, 512)).thenReturn(List.of(order(2, 3)));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            var lost = CompletableFuture.<SendResult<String, Object>>failedFuture(new IllegalStateException("unconfirmed"));
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), any(String.class), any())).thenReturn(lost);
            when(mapper.lockPendingEventOwners(any())).thenReturn(List.of(order(1, 2), order(2, 3)));
            var expected = List.of(new SeckillOrderMapper.EventAck("0001", 1, 2),
                    new SeckillOrderMapper.EventAck("0002", 2, 2));
            when(mapper.acknowledgeEventMasks(expected)).thenReturn(1, 2);
            assertThrows(IllegalStateException.class, relay::publishPending);
            relay.publishPending();
            verify(mapper).pendingEvents(3, null, null, 512);
            verify(mapper, times(2)).acknowledgeEventMasks(expected);
        } finally {
            relay.destroy();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void groupedAcknowledgmentsAreDisabledOnShards() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32);
        var env = new org.springframework.mock.env.MockEnvironment().withProperty("mall.order.outbox-combined-ack", "true");
        env.setActiveProfiles("sharding");
        relay.configureAcknowledgments(env);
        try {
            when(mapper.pendingEventWindow(512)).thenReturn(List.of(order(1, 3)));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            relay.publishPending();
            verify(mapper, never()).lockPendingEventOwners(any());
            verify(mapper).lockAcknowledgeableEvents(eq(1), any());
            verify(mapper).lockAcknowledgeableEvents(eq(2), any());
        } finally {
            relay.destroy();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void createdCountersObserveSkipLockedResendWhenReuseDisabledByDefault() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32);
        var registry = new SimpleMeterRegistry();
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment());
        relay.bindMeters(registry);
        try {
            var row = createdOrder(1, 1, 88L, 2, -3);
            var lockedProjection = new SeckillOrder();
            lockedProjection.setOrderId(row.getOrderId());
            lockedProjection.setUserId(row.getUserId());
            when(mapper.pendingEventWindow(512)).thenReturn(List.of(row), List.of(row));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            when(mapper.lockAcknowledgeableEvents(1, List.of(row))).thenReturn(List.of(), List.of(lockedProjection));
            when(mapper.acknowledgeEvents(1, List.of(lockedProjection))).thenReturn(1);

            relay.publishPending();
            assertEquals(0.0, registry.get("mall.order.outbox.created.reuse.enabled").gauge().value());
            assertEquals(1.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.skipped").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.created.acked").functionCounter().count());

            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("88"), any());
            assertEquals(2.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.skipped").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.acked").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void createdAckReuseAvoidsDuplicateSendAtMostOnceAndWorksWithCombinedAck() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var now = new AtomicLong(1_000L);
        var scheduler = mock(ScheduledExecutorService.class);
        var relay = new OrderEventRelay(mapper, kafka, TransactionOperations.withoutTransaction(), 512, 32, true, 0L, scheduler, now::get);
        var registry = new SimpleMeterRegistry();
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment()
                .withProperty("mall.order.outbox-combined-ack", "true")
                .withProperty("mall.order.outbox-reuse-created-ack", "true"));
        relay.bindMeters(registry);
        try {
            var firstCreated = createdOrder(1, 1, 77L, 1, -3);
            var firstPaid = createdOrder(1, 3, 77L, 1, -3);
            firstPaid.setPayTime(LocalDateTime.of(2026, 1, 1, 2, 0));
            var secondContended = createdOrder(2, 1, 78L, 1, -3);
            when(mapper.pendingEventWindow(512)).thenReturn(
                    List.of(firstCreated),
                    List.of(firstPaid),
                    List.of(secondContended),
                    List.of(secondContended),
                    List.of(secondContended));
            when(kafka.send(any(String.class), any(String.class), any())).thenReturn(CompletableFuture.completedFuture(null));
            when(mapper.lockAcknowledgeableEvents(1, List.of(firstCreated))).thenReturn(List.of());
            when(mapper.lockPendingEventOwners(List.of(new SeckillOrderMapper.EventAck("0001", 1, 3))))
                    .thenReturn(List.of(order(1, 3)));
            when(mapper.acknowledgeEventMasks(List.of(new SeckillOrderMapper.EventAck("0001", 1, 3)))).thenReturn(1);

            relay.publishPending();
            assertEquals(1.0, registry.get("mall.order.outbox.created.reuse.enabled").gauge().value());
            assertEquals(1.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.skipped").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
            assertEquals(0.0, registry.get("mall.order.outbox.created.acked").functionCounter().count());

            now.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
            relay.publishPending();
            verify(kafka, times(1)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("77"), any());
            verify(kafka, times(1)).send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq("0001"), any());
            assertEquals(1.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.skipped").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.created.acked").functionCounter().count());
            assertEquals(1.0, registry.get("mall.order.outbox.combined.rounds").functionCounter().count());

            when(mapper.lockAcknowledgeableEvents(1, List.of(secondContended)))
                    .thenReturn(List.of(), List.of(), List.of(secondContended));
            when(mapper.acknowledgeEvents(1, List.of(secondContended))).thenReturn(1);

            relay.publishPending();
            relay.publishPending();
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("78"), any());
            assertEquals(3.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            assertEquals(3.0, registry.get("mall.order.outbox.created.skipped").functionCounter().count());
            assertEquals(2.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
            assertEquals(2.0, registry.get("mall.order.outbox.created.acked").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void createdAckReuseExpiresAndNeverCachesFailuresRollbackOrPaidEvents() {
        var mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var txManager = mock(PlatformTransactionManager.class);
        var now = new AtomicLong(10_000L);
        var scheduler = mock(ScheduledExecutorService.class);
        var relay = new OrderEventRelay(mapper, kafka, new TransactionTemplate(txManager), 512, 32, true, 0L, scheduler, now::get);
        var registry = new SimpleMeterRegistry();
        relay.configureAcknowledgments(new org.springframework.mock.env.MockEnvironment()
                .withProperty("mall.order.outbox-reuse-created-ack", "true"));
        relay.bindMeters(registry);
        try {
            var brokerFailed = createdOrder(1, 1, 91L, 1, -3);
            var txFailed = createdOrder(2, 1, 92L, 1, -3);
            var paidSkipped = createdOrder(3, 2, 93L, 1, -3);
            var expiring = createdOrder(4, 1, 94L, 1, -3);
            var mutatedBefore = createdOrder(5, 1, 95L, 1, -3);
            var mutatedAfter = createdOrder(5, 1, 95L, 2, -3);
            when(mapper.pendingEventWindow(512)).thenReturn(
                    List.of(brokerFailed),
                    List.of(brokerFailed),
                    List.of(txFailed),
                    List.of(paidSkipped),
                    List.of(paidSkipped),
                    List.of(expiring),
                    List.of(expiring),
                    List.of(mutatedBefore),
                    List.of(mutatedAfter));
            when(mapper.pendingEvents(1, null, null, 512)).thenReturn(List.of(txFailed));
            var failedSend = CompletableFuture.<SendResult<String, Object>>failedFuture(new IllegalStateException("broker down"));
            var okSend = CompletableFuture.<SendResult<String, Object>>completedFuture(null);
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("91"), any())).thenReturn(failedSend, okSend);
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("92"), any())).thenReturn(okSend);
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq("0003"), any())).thenReturn(okSend);
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("94"), any())).thenReturn(okSend);
            when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("95"), any())).thenReturn(okSend);

            var rollbackTx = new SimpleTransactionStatus();
            when(txManager.getTransaction(any())).thenReturn(
                    new SimpleTransactionStatus(),
                    rollbackTx,
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus(),
                    new SimpleTransactionStatus());
            doThrow(new IllegalStateException("commit error")).when(txManager).commit(rollbackTx);

            when(mapper.lockAcknowledgeableEvents(1, List.of(brokerFailed))).thenReturn(List.of(brokerFailed));
            when(mapper.acknowledgeEvents(1, List.of(brokerFailed))).thenReturn(1);
            relay.publishPending();
            assertEquals(0.0, registry.get("mall.order.outbox.created.sent").functionCounter().count());
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("91"), any());

            when(mapper.lockAcknowledgeableEvents(1, List.of(txFailed))).thenReturn(List.of(), List.of(txFailed));
            when(mapper.acknowledgeEvents(1, List.of(txFailed))).thenReturn(1);
            assertThrows(IllegalStateException.class, relay::publishPending);
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("92"), any());

            when(mapper.lockAcknowledgeableEvents(2, List.of(paidSkipped))).thenReturn(List.of(), List.of(paidSkipped));
            when(mapper.acknowledgeEvents(2, List.of(paidSkipped))).thenReturn(1);
            relay.publishPending();
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_ORDER_PAID), eq("0003"), any());

            when(mapper.lockAcknowledgeableEvents(1, List.of(expiring))).thenReturn(List.of(), List.of(expiring));
            when(mapper.acknowledgeEvents(1, List.of(expiring))).thenReturn(1);
            relay.publishPending();
            now.addAndGet(OrderEventRelay.CREATED_ACK_REUSE_TTL_NANOS);
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("94"), any());

            when(mapper.lockAcknowledgeableEvents(1, List.of(mutatedBefore))).thenReturn(List.of());
            when(mapper.lockAcknowledgeableEvents(1, List.of(mutatedAfter))).thenReturn(List.of(mutatedAfter));
            when(mapper.acknowledgeEvents(1, List.of(mutatedAfter))).thenReturn(1);
            relay.publishPending();
            relay.publishPending();
            verify(kafka, times(2)).send(eq(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED), eq("95"), any());
            assertEquals(0.0, registry.get("mall.order.outbox.created.reused").functionCounter().count());
        } finally {
            relay.destroy();
            registry.close();
        }
    }

    private static SeckillOrder createdOrder(int id, int flags, long activityId, int quantity, int stockBucket) {
        var row = order(id, flags);
        row.setActivityId(activityId);
        row.setQuantity(quantity);
        row.setStockBucket(stockBucket);
        row.setCreateTime(LocalDateTime.of(2026, 1, 1, 1, 0));
        return row;
    }

    private static SeckillOrder order(int id, int flags) {
        var row = new SeckillOrder();
        row.setOrderId("%04d".formatted(id));
        row.setUserId((long) id);
        row.setEventFlags(flags);
        return row;
    }
}
