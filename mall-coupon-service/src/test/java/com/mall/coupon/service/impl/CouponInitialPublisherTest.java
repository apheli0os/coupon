package com.mall.coupon.service.impl;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CouponInitialPublisherTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @AfterEach
    void clean() {
        metrics.close();
    }

    private double actions(String outcome) {
        return metrics.get("mall.coupon.issue.publisher.actions").tag("outcome", outcome).counter().count();
    }

    @Test
    void queueCapacityIsExplicitAndBounded() {
        assertThrows(IllegalArgumentException.class, () -> new CouponInitialPublisher(0, metrics));
        assertThrows(IllegalArgumentException.class, () -> new CouponInitialPublisher(4097, metrics));
    }

    @Test
    void saturationFallsBackToTheCallerAndNormalShutdownDrainsTheAcceptedTask() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var count = new AtomicInteger();
        var thread = new AtomicReference<Thread>();
        try (var publisher = new CouponInitialPublisher(1, metrics)) {
            try {
                publisher.submit(() -> {
                    entered.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    count.incrementAndGet();
                });
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                publisher.submit(count::incrementAndGet);
                publisher.submit(() -> thread.set(Thread.currentThread()));
                assertEquals(Thread.currentThread(), thread.get());
                assertEquals(0, count.get());
                assertEquals(1, metrics.get("mall.coupon.issue.publisher.depth").gauge().value());
                assertEquals(1, metrics.get("mall.coupon.issue.publisher.capacity").gauge().value());
            } finally {
                release.countDown();
            }
        }
        assertEquals(2, count.get());
        assertEquals(2, actions("queued"));
        assertEquals(1, actions("inline"));
        assertEquals(0, actions("abandoned"));
        assertEquals(2, metrics.get("mall.coupon.issue.publisher.delay").timer().count());
    }

    @Test
    void interruptionCountsUnstartedWorkAndNeverRunsItTwice() throws Exception {
        var publisher = new CouponInitialPublisher(1, metrics);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stopped = new CountDownLatch(1);
        var sends = new AtomicInteger();
        try {
            publisher.submit(() -> {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    stopped.countDown();
                }
            });
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            publisher.submit(sends::incrementAndGet);
            Thread.currentThread().interrupt();
            publisher.close();
            assertTrue(Thread.interrupted());
            assertTrue(stopped.await(2, TimeUnit.SECONDS));
            assertEquals(1, actions("abandoned"));
            assertEquals(0, sends.get());
            publisher.submit(sends::incrementAndGet);
            assertEquals(1, sends.get());
            assertEquals(1, actions("inline"));
            assertFalse(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            release.countDown();
            publisher.close();
        }
    }
}
