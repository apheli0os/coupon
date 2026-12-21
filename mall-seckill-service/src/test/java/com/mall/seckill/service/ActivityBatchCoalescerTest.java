package com.mall.seckill.service;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ActivityBatchCoalescerTest {
    private final ActivityBatchCoalescer<String, String> coalescer = new ActivityBatchCoalescer<>();

    @Test
    void fullQueueRejectsNewWorkAndOnlyUnassignedWaitersCanExpire() throws Exception {
        var held = new Gate();
        var leader = launch("first", batch -> {
            held.pause();
            return batch;
        });
        held.awaitEntered();
        try {
            var waiting = enqueue("second", List::copyOf, 1);
            assertFalse(assertThrows(ActivityBatchCoalescer.QueueRejected.class, () ->
                    coalescer.submit(1, "full", 2, 1, Duration.ofSeconds(1), List::copyOf)).timedOut());
            assertTrue(assertThrows(ActivityBatchCoalescer.QueueRejected.class, () ->
                    coalescer.submit(1, "late", 2, 2, Duration.ofMillis(25), List::copyOf)).timedOut());
            assertEquals(1, coalescer.queuedCount(1));
            held.resume();
            assertEquals("first", leader.result());
            assertEquals("second", waiting.result());
            assertEquals(0, coalescer.activeCount());
        } finally {
            held.resume();
        }
    }

    @Test
    void handsOffBoundedFifoBatchesAndRetiresTheActivity() throws Exception {
        var firstBatch = new Gate();
        var secondBatch = new Gate();
        Function<List<String>, List<String>> process = items -> {
            switch (items.get(0)) {
                case "one" -> {
                    assertEquals(List.of("one"), items);
                    firstBatch.pause();
                }
                case "two" -> {
                    assertEquals(List.of("two", "three"), items);
                    secondBatch.pause();
                }
                default -> assertEquals(List.of("four"), items);
            }
            return items;
        };
        var first = launch("one", process);
        firstBatch.awaitEntered();
        var two = enqueue("two", process, 1);
        var three = enqueue("three", process, 2);
        var four = enqueue("four", process, 3);
        assertEquals("separate", coalescer.submit(2, "separate", 2, List::copyOf));
        firstBatch.resume();
        secondBatch.awaitEntered();
        assertEquals("one", first.result());
        assertFalse(two.task().isDone());
        assertEquals(1, coalescer.queuedCount(1));
        secondBatch.resume();
        assertEquals("two", two.result());
        assertEquals("three", three.result());
        assertEquals("four", four.result());
        assertEquals(0, coalescer.activeCount());
    }

    @Test
    void cancelsAQueuedWaiterAndHandsOffAfterAnUnexpectedLeaderFailure() throws Exception {
        var batch = new Gate();
        var failure = new AssertionError("leader failure");
        Function<List<String>, List<String>> process = items -> {
            if (items.contains("one")) {
                batch.pause();
                throw failure;
            }
            assertEquals(List.of("three"), items);
            return items;
        };
        var first = launch("one", process);
        batch.awaitEntered();
        var cancelled = enqueue("two", process, 1);
        var live = enqueue("three", process, 2);
        cancelled.thread().interrupt();
        assertInstanceOf(CancellationException.class, assertThrows(ExecutionException.class, cancelled::result).getCause());
        assertEquals(1, coalescer.queuedCount(1));
        batch.resume();
        assertSame(failure, assertThrows(ExecutionException.class, first::result).getCause());
        assertEquals("three", live.result());
        assertEquals(0, coalescer.activeCount());
    }

    private Caller enqueue(String item, Function<List<String>, List<String>> process, int expected) {
        Caller caller = launch(item, process);
        await().atMost(Duration.ofSeconds(5)).until(() -> coalescer.queuedCount(1) == expected);
        return caller;
    }

    private Caller launch(String item, Function<List<String>, List<String>> process) {
        var task = new FutureTask<>(() -> coalescer.submit(1, item, 2, process));
        var thread = new Thread(task, item);
        thread.setDaemon(true);
        thread.start();
        return new Caller(thread, task);
    }

    private record Caller(Thread thread, FutureTask<String> task) {
        String result() throws Exception {
            return task.get(5, TimeUnit.SECONDS);
        }
    }

    private record Gate(CountDownLatch entered, CountDownLatch proceed) {
        Gate() {
            this(new CountDownLatch(1), new CountDownLatch(1));
        }

        void pause() {
            entered.countDown();
            try {
                assertTrue(proceed.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            }
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        }

        void resume() {
            proceed.countDown();
        }
    }
}
