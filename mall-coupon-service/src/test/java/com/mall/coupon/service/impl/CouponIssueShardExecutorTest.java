package com.mall.coupon.service.impl;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CouponIssueShardExecutorTest {
    @Test
    void parallelismIncludesConcurrentSingleShardCallsAndSaturatedQueue() throws Exception {
        var callers = Executors.newFixedThreadPool(3);
        var occupied = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        var completed = new AtomicInteger();
        Consumer<Integer> work = item -> {
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            occupied.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
                completed.incrementAndGet();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            } finally {
                active.decrementAndGet();
            }
        };
        try (var executor = new CouponIssueShardExecutor(2)) {
            var batch = IntStream.range(0, 32).boxed().toList();
            var first = callers.submit(() -> executor.execute(batch, work));
            var ready = new CountDownLatch(2);
            try {
                assertTrue(occupied.await(5, TimeUnit.SECONDS));
                var second = callers.submit(() -> {
                    ready.countDown();
                    executor.execute(batch, work);
                });
                var single = callers.submit(() -> {
                    ready.countDown();
                    executor.execute(List.of(1), work);
                });
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                release.countDown();
                first.get(10, TimeUnit.SECONDS);
                second.get(10, TimeUnit.SECONDS);
                single.get(10, TimeUnit.SECONDS);
                assertEquals(2, peak.get());
                assertEquals(65, completed.get());
            } finally {
                release.countDown();
            }
        } finally {
            callers.shutdownNow();
        }
    }

    @Test
    void drainsEveryShardAndReportsTransientFailureAheadOfConflict() {
        for (int parallelism : List.of(1, 2)) {
            var outage = new DataAccessResourceFailureException("lost connection");
            var conflict = new DataIntegrityViolationException("invalid");
            var completed = new AtomicInteger();
            var executor = new CouponIssueShardExecutor(parallelism);
            try (executor) {
                var failure = assertThrows(DataAccessResourceFailureException.class,
                        () -> executor.execute(List.of(1, 2, 3, 4, 5), value -> {
                            if (value == 1) {
                                throw conflict;
                            }
                            if (value == 2) {
                                throw outage;
                            }
                            completed.incrementAndGet();
                        }));
                assertSame(outage, failure);
                assertSame(conflict, failure.getSuppressed()[0]);
                assertEquals(3, completed.get());
            }
            assertThrows(RejectedExecutionException.class, () -> executor.execute(List.of(1), completed::addAndGet));
        }
    }

    @Test
    void singleRouteStaysOnCallerThread() {
        var caller = Thread.currentThread();
        try (var executor = new CouponIssueShardExecutor(2)) {
            executor.execute(List.of(1), value -> assertSame(caller, Thread.currentThread()));
        }
        assertThrows(IllegalArgumentException.class, () -> new CouponIssueShardExecutor(0));
    }
}
