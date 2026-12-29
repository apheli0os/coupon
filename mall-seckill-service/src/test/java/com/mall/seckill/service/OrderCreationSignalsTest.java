package com.mall.seckill.service;

import com.mall.common.context.UserContext;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.controller.OrderCreationController;
import com.mall.seckill.domain.vo.SeckillResultVO;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OrderCreationSignalsTest {
    private static SeckillOrderMessage created(long activity, long user, String order) {
        var event = new SeckillOrderMessage();
        event.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        event.setActivityId(activity);
        event.setUserId(user);
        event.setOrderId(order);
        return event;
    }

    @Test
    void onlyTheMatchingCommitWakesTheReadAndTheAuthoritativeResultWins() {
        var metrics = new SimpleMeterRegistry();
        try {
            var signals = new OrderCreationSignals(Runnable::run, metrics, 2, 5000);
            var calls = new AtomicInteger();
            var result = signals.read(10L, 7L, "order", calls::incrementAndGet).toCompletableFuture();
            var wrongMode = created(10L, 7L, "order");
            wrongMode.setStockBucket(1);
            signals.afterCreation(null);
            signals.afterCreation(List.of(wrongMode, created(11, 7, "order"), created(10, 8, "order"), created(10, 7, "other")));
            assertFalse(result.isDone());
            assertEquals(0, calls.get());
            assertEquals(0, signals.read(10L, 7L, "order", calls::get).toCompletableFuture().join());
            signals.afterCreation(List.of(created(10, 7, "order"), created(10, 7, "order")));
            assertEquals(1, result.join());
            assertEquals(1, calls.get());
            assertEquals("cancelled", signals.read(10, 7, "order", () -> "cancelled").toCompletableFuture().join());
            assertEquals(1.0, count(metrics, "direct"));
            assertEquals(1.0, count(metrics, "skipped"));
            assertEquals(1.0, count(metrics, "signalled"));
            assertEquals(0.0, metrics.get("mall.seckill.creation.read.waiting").gauge().value());
        } finally {
            metrics.close();
        }
    }

    @Test
    void fullWaitersCancellationMissedSignalsAndExecutorFailureReturnAllSlots() throws Exception {
        var metrics = new SimpleMeterRegistry();
        try {
            var signals = new OrderCreationSignals(Runnable::run, metrics, 1, 5000);
            var first = signals.read(10, 7, "order", () -> 42).toCompletableFuture();
            assertEquals("direct", signals.read(10, 9, "new", () -> "direct").toCompletableFuture().join());
            first.cancel(false);
            assertEquals(0.0, metrics.get("mall.seckill.creation.read.waiting").gauge().value());
            var next = signals.read(10, 7, "other", () -> { throw new IllegalStateException(); }).toCompletableFuture();
            signals.afterCreation(List.of(created(10, 7, "other")));
            assertThrows(CompletionException.class, next::join);
            assertEquals(0.0, metrics.get("mall.seckill.creation.read.waiting").gauge().value());
            var missed = new OrderCreationSignals(Runnable::run, metrics, 1, 1);
            assertEquals(5, missed.read(10, 7, "unseen", () -> 5).toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals(1.0, count(metrics, "timeout"));
            var rejected = new OrderCreationSignals(task -> { throw new RejectedExecutionException(); }, metrics, 1, 5000);
            var blocked = rejected.read(10, 7, "lost", () -> 6).toCompletableFuture();
            rejected.afterCreation(List.of(created(10, 7, "lost")));
            assertThrows(CompletionException.class, blocked::join);
            var recovered = rejected.read(10, 7, "next", () -> 7).toCompletableFuture();
            assertFalse(recovered.isDone());
            recovered.cancel(false);
        } finally {
            metrics.close();
        }
    }

    @Test
    void longerWaitIsBoundedAndAlwaysChecksTheOriginalOrder() throws Exception {
        var meters = new SimpleMeterRegistry();
        try {
            assertThrows(IllegalArgumentException.class, () -> new OrderCreationSignals(Runnable::run, meters, -1));
            assertThrows(IllegalArgumentException.class, () -> new OrderCreationSignals(Runnable::run, meters, 101));
            assertEquals(500, java.util.stream.LongStream.range(1, 1001)
                    .filter(buyer -> OrderCreationSignals.extendedBuyer(buyer, 50)).count());
            assertFalse(OrderCreationSignals.extendedBuyer(0, 100));
            assertFalse(OrderCreationSignals.extendedBuyer(7, 0));
            var signals = new OrderCreationSignals(Runnable::run, meters, 4, 5000, 100);
            var reads = new AtomicInteger();
            var first = signals.read(1, 1, "a", reads::incrementAndGet).toCompletableFuture();
            var second = signals.read(1, 2, "b", reads::incrementAndGet).toCompletableFuture();
            assertEquals(1, meters.get("mall.seckill.creation.read.extended.granted").counter().count());
            assertEquals(1, meters.get("mall.seckill.creation.read.extended.waiting").gauge().value());
            signals.afterCreation(List.of(created(1, 2, "a")));
            assertFalse(first.isDone());
            first.cancel(false);
            assertEquals(0, meters.get("mall.seckill.creation.read.extended.waiting").gauge().value());
            var third = signals.read(1, 3, "c", reads::incrementAndGet).toCompletableFuture();
            signals.afterCreation(List.of(created(1, 3, "c")));
            assertEquals(1, third.get(2, TimeUnit.SECONDS));
            second.cancel(false);
            assertEquals(0, meters.get("mall.seckill.creation.read.waiting").gauge().value());
            assertEquals(0, meters.get("mall.seckill.creation.read.extended.waiting").gauge().value());
            assertEquals(2, meters.get("mall.seckill.creation.read.extended.granted").counter().count());
            assertEquals(3, meters.get("mall.seckill.creation.read.extended.selected").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void lostNotificationOrExecutorRejectionReleasesBothPermits() throws Exception {
        var meters = new SimpleMeterRegistry();
        var rejecting = new SimpleMeterRegistry();
        try {
            var signals = new OrderCreationSignals(Runnable::run, meters, 100);
            assertEquals(65, signals.notificationBudget(false));
            assertEquals(200, signals.notificationBudget(true));
            var result = signals.read(7, 21, "unseen", () -> 42).toCompletableFuture();
            assertEquals(42, result.get(3, TimeUnit.SECONDS));
            assertEquals(1, meters.get("mall.seckill.creation.read.extended.timeout").counter().count());
            await().atMost(2, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(0, meters.get("mall.seckill.creation.read.extended.waiting").gauge().value()));
            var rejected = new OrderCreationSignals(task -> { throw new RejectedExecutionException(); },
                    rejecting, 4, 5000, 100);
            var future = rejected.read(7, 21, "lost", () -> 1).toCompletableFuture();
            rejected.afterCreation(List.of(created(7, 21, "lost")));
            assertThrows(CompletionException.class, future::join);
            assertEquals(0, rejecting.get("mall.seckill.creation.read.extended.waiting").gauge().value());
            assertEquals(0, rejecting.get("mall.seckill.creation.read.waiting").gauge().value());
        } finally {
            rejecting.close();
            meters.close();
        }
    }

    @Test
    void controllerReadsUnderTheOriginalOwnerWithoutTrustingAnEventAsAnOrder() {
        var registry = new SimpleMeterRegistry();
        try {
            var service = mock(SeckillService.class);
            var signals = new OrderCreationSignals(Runnable::run, registry);
            var controller = new OrderCreationController(service, signals);
            var actual = new SeckillResultVO();
            actual.setMessage("pending");
            when(service.prepareResult(11L, "session")).thenReturn(() -> actual);
            UserContext.set(5L);
            var response = controller.result(11L, "session").toCompletableFuture();
            UserContext.clear();
            signals.afterCreation(List.of(created(11, 5, "session")));
            assertSame(actual, response.join().getData());
        } finally {
            registry.close();
            UserContext.clear();
        }
    }

    private static double count(SimpleMeterRegistry metrics, String outcome) {
        return metrics.get("mall.seckill.creation.read").tag("outcome", outcome).counter().count();
    }
}
