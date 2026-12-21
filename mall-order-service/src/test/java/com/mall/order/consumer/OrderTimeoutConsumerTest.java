package com.mall.order.consumer;

import com.mall.order.domain.dto.OrderSweepPage;
import com.mall.order.domain.dto.OrderSweepPage.Key;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.scheduling.support.SimpleTriggerContext;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderTimeoutConsumerTest {
    private final RedissonClient redis = mock();
    private final RLock lock = mock();
    private final OrderService orders = mock();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final OrderTimeoutConsumer job = new OrderTimeoutConsumer(orders, redis, metrics,
            Duration.ofSeconds(30), Duration.ofMillis(250));

    @BeforeEach
    void setUp() throws InterruptedException {
        when(redis.getLock(anyString())).thenReturn(lock);
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
    }

    @Test
    void coalescesDurableReturnsPerActivityAndKeepsOtherRoutesIndependent() {
        var rows = page(0, 4);
        for (var row : rows) {
            row.setActivityId(11L);
            row.setStockBucket(-1);
        }
        rows.get(2).setActivityId(12L);
        rows.get(3).setStockBucket(3);
        when(orders.expiredUnpaidPage(any())).thenReturn(rows);
        when(orders.pendingStockRestorePage(any())).thenReturn(rows);
        job.scanTimeoutOrders();
        verify(orders).cancelExpiredBatch(11, rows.subList(0, 2));
        verify(orders).restoreCancelledBatch(11, rows.subList(0, 2));
        for (var row : rows.subList(2, 4)) {
            verify(orders).cancelExpired(row);
            verify(orders).restoreStockForCancelledOrder(row);
        }
    }

    @Test
    void bucketsOfOneActivityShareTheRedisCallButNeverItsSqlOrOrdinaryReturns() {
        var rows = page(0, 5);
        for (var row : rows) {
            row.setActivityId(11L);
        }
        rows.get(0).setStockBucket(1);
        rows.get(1).setStockBucket(15);
        rows.get(2).setStockBucket(-1);
        rows.get(3).setStockBucket(-1);
        rows.get(4).setStockBucket(-2);
        when(orders.expiredUnpaidPage(any())).thenReturn(rows);
        job.scanTimeoutOrders();
        verify(orders).cancelExpiredBatch(11, rows.subList(0, 2));
        verify(orders).cancelExpiredBatch(11, rows.subList(2, 4));
        verify(orders).cancelExpired(rows.get(4));
    }

    @Test
    void duplicateOrderIdsWithDifferentOwnersCannotBlockOrReleaseTheirNeighbors() {
        var rows = page(0, 4);
        for (int i = 0; i < rows.size(); i++) {
            rows.get(i).setActivityId(11L);
            rows.get(i).setUserId(200L + i);
            rows.get(i).setStockBucket(i);
        }
        rows.get(1).setOrderId(rows.get(0).getOrderId());
        when(orders.expiredUnpaidPage(any())).thenReturn(rows);
        when(orders.pendingStockRestorePage(any())).thenReturn(rows);
        job.scanTimeoutOrders();
        verify(orders).cancelExpiredBatch(11, rows.subList(2, 4));
        verify(orders).restoreCancelledBatch(11, rows.subList(2, 4));
        verify(orders, never()).cancelExpired(any());
        verify(orders, never()).restoreStockForCancelledOrder(any());
        for (String stage : List.of("expiry", "restore")) {
            assertEquals(2, metrics.get("mall.order.sweep.failed").tag("stage", stage).counter().count());
        }
    }

    @Test
    void finishingOneSnapshotImmediatelySchedulesAlreadyDueLaterOrders() {
        var rows = page(0, 101);
        var through = Key.of(rows.get(99));
        when(orders.expiredUnpaidPage(OrderSweepPage.first(100))).thenReturn(rows.subList(0, 100));
        when(orders.expiredUnpaidPage(OrderSweepPage.last())).thenReturn(List.of(rows.get(99)));
        when(orders.expiredUnpaidPage(new OrderSweepPage(through, null, 1, false))).thenReturn(List.of(rows.get(100)));
        var tasks = new ScheduledTaskRegistrar();
        job.configureTasks(tasks);
        job.scanTimeoutOrders();
        var context = new SimpleTriggerContext(Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
        assertEquals(Instant.EPOCH.plusMillis(250), tasks.getTriggerTaskList().get(0).getTrigger().nextExecution(context));
        verify(orders, never()).cancelExpired(rows.get(100));
    }

    @Test
    void blockedFrontPageDoesNotStarveLaterOrdersOrLoopOnFailures() {
        var blocked = page(0, 100);
        var tail = page(100, 5);
        var boundary = Key.of(tail.get(4));
        var first = OrderSweepPage.first(100);
        var next = new OrderSweepPage(Key.of(blocked.get(99)), boundary, 100, false);
        when(orders.pendingStockRestorePage(first)).thenReturn(blocked);
        when(orders.pendingStockRestorePage(OrderSweepPage.last())).thenReturn(List.of(tail.get(4)));
        when(orders.pendingStockRestorePage(next)).thenReturn(tail);
        doThrow(new IllegalStateException("temporary failure")).when(orders).restoreStockForCancelledOrder(blocked.get(0));
        job.scanTimeoutOrders();
        verify(orders).restoreStockForCancelledOrder(blocked.get(0));
        verify(orders).restoreStockForCancelledOrder(tail.get(4));
        assertEquals(105, metrics.get("mall.order.sweep.attempted").tag("stage", "restore").counter().count());
        assertEquals(1, metrics.get("mall.order.sweep.failed").tag("stage", "restore").counter().count());
        job.scanTimeoutOrders();
        verify(orders, times(2)).pendingStockRestorePage(first);
        verify(lock, times(2)).unlock();
    }

    @Test
    void saturatedSweepResumesAtTheSameCeilingAndReturnsToIdleAfterCatchingUp() {
        var rows = page(0, 2001);
        when(orders.expiredUnpaidPage(any())).thenAnswer(call -> {
            OrderSweepPage page = call.getArgument(0);
            if (page.descending()) {
                return List.of(rows.get(2000));
            }
            int start = page.after() == null ? 0 : Integer.parseInt(page.after().orderId()) + 1;
            return rows.subList(start, Math.min(start + page.limit(), rows.size()));
        });
        var tasks = new ScheduledTaskRegistrar();
        job.configureTasks(tasks);
        var trigger = tasks.getTriggerTaskList().get(0).getTrigger();
        var context = new SimpleTriggerContext(Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
        job.scanTimeoutOrders();
        verify(orders, times(2000)).cancelExpired(any());
        verify(orders, never()).cancelExpired(rows.get(2000));
        assertEquals(Instant.EPOCH.plusMillis(250), trigger.nextExecution(context));
        job.scanTimeoutOrders();
        verify(orders).expiredUnpaidPage(new OrderSweepPage(Key.of(rows.get(1999)), Key.of(rows.get(2000)), 100, false));
        verify(orders).cancelExpired(rows.get(2000));
        verify(orders).cancelExpired(rows.get(0));
        assertEquals(Instant.EPOCH.plusSeconds(30), trigger.nextExecution(context));
    }

    @Test
    void oneUnavailableQueryDoesNotSuppressTheOtherSweep() {
        when(orders.expiredUnpaidPage(any())).thenThrow(new IllegalStateException("query failed"));
        job.scanTimeoutOrders();
        verify(orders).pendingStockRestorePage(OrderSweepPage.first(100));
        verify(lock).unlock();
        assertEquals(1, metrics.get("mall.order.sweep.failed").tag("stage", "expiry").counter().count());
    }

    @Test
    void anotherInstanceOwnsTheLock() throws InterruptedException {
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(false);
        job.scanTimeoutOrders();
        verifyNoInteractions(orders);
        verify(lock, never()).unlock();
    }

    private static List<SeckillOrder> page(int from, int count) {
        return IntStream.range(from, from + count).mapToObj(index -> {
            var row = new SeckillOrder();
            row.setCreateTime(LocalDateTime.of(2026, 1, 1, 0, 0));
            row.setOrderId(String.format("%04d", index));
            return row;
        }).toList();
    }
}
