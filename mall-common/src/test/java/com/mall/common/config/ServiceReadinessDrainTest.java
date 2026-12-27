package com.mall.common.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.availability.ApplicationAvailabilityBean;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.Ordered;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServiceReadinessDrainTest {
    @Test
    void duplicateCloseDoesNotBlockOrBeginASecondGracePeriod() throws Exception {
        try (var context = new GenericApplicationContext(); var child = new GenericApplicationContext(context)) {
            var availability = new ApplicationAvailabilityBean();
            context.addApplicationListener(availability);
            context.refresh();
            child.refresh();
            AvailabilityChangeEvent.publish(context, ReadinessState.ACCEPTING_TRAFFIC);
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var events = new AtomicInteger();
            var drain = new ServiceReadinessDrain(context, 60000, delay -> {
                assertEquals(60000, delay);
                assertEquals(ReadinessState.REFUSING_TRAFFIC, availability.getReadinessState());
                events.incrementAndGet();
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            });
            assertEquals(Ordered.HIGHEST_PRECEDENCE, drain.getOrder());
            drain.onApplicationEvent(new ContextClosedEvent(child));
            assertEquals(ReadinessState.ACCEPTING_TRAFFIC, availability.getReadinessState());
            var pool = Executors.newFixedThreadPool(2);
            try {
                var event = new ContextClosedEvent(context);
                var first = pool.submit(() -> drain.onApplicationEvent(event));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertFalse(first.isDone());
                pool.submit(() -> drain.onApplicationEvent(event)).get(2, TimeUnit.SECONDS);
                release.countDown();
                first.get(5, TimeUnit.SECONDS);
                assertEquals(1, events.get());
            } finally {
                release.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void disabledAndInvalidSettingsNeverStartTheGracePeriod() {
        try (var context = new GenericApplicationContext()) {
            assertThrows(IllegalArgumentException.class, () -> new ServiceReadinessDrain(context, -1, Thread::sleep));
            assertThrows(IllegalArgumentException.class, () -> new ServiceReadinessDrain(context, 60001, Thread::sleep));
            var events = new AtomicInteger();
            var drain = new ServiceReadinessDrain(context, 0, delay -> events.incrementAndGet());
            drain.onApplicationEvent(new ContextClosedEvent(context));
            assertEquals(0, events.get());
        }
    }

    @Test
    void interruptionKeepsTheServiceUnreadyAndPreservesCancellation() {
        try (var context = new GenericApplicationContext()) {
            var availability = new ApplicationAvailabilityBean();
            context.addApplicationListener(availability);
            context.refresh();
            AvailabilityChangeEvent.publish(context, ReadinessState.ACCEPTING_TRAFFIC);
            var drain = new ServiceReadinessDrain(context, 15, delay -> {
                throw new InterruptedException();
            });
            try {
                drain.onApplicationEvent(new ContextClosedEvent(context));
                assertTrue(Thread.currentThread().isInterrupted());
                assertEquals(ReadinessState.REFUSING_TRAFFIC, availability.getReadinessState());
            } finally {
                Thread.interrupted();
            }
        }
    }
}
