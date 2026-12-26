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
