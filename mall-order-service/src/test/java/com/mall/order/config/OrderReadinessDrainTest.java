package com.mall.order.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.availability.ApplicationAvailabilityBean;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.Ordered;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderReadinessDrainTest {
    @Test
    void applicationRefusesTrafficBeforeGraceAndOnlyForItsOwnClose() {
        var events = new ArrayList<String>();
        try (var context = new GenericApplicationContext(); var child = new GenericApplicationContext(context)) {
            var state = new ApplicationAvailabilityBean();
            context.addApplicationListener(state);
            var listener = new OrderReadinessDrain(context, 3500, delay -> {
                assertEquals(ReadinessState.REFUSING_TRAFFIC, state.getReadinessState());
                events.add("drain-" + delay);
            });
            assertEquals(Ordered.HIGHEST_PRECEDENCE, listener.getOrder());
            context.addApplicationListener(listener);
            context.refresh();
            child.refresh();
            AvailabilityChangeEvent.publish(context, ReadinessState.ACCEPTING_TRAFFIC);
            child.close();
            assertEquals(ReadinessState.ACCEPTING_TRAFFIC, state.getReadinessState());
            assertTrue(events.isEmpty());
            context.close();
            listener.onApplicationEvent(new ContextClosedEvent(context));
            assertEquals(List.of("drain-3500"), events);
            assertEquals(ReadinessState.REFUSING_TRAFFIC, state.getReadinessState());
        }
    }

    @Test
    void invalidGraceIsRejectedAndDisabledGraceDoesNotDelayShutdown() {
        try (var context = new GenericApplicationContext()) {
            assertThrows(IllegalArgumentException.class, () -> new OrderReadinessDrain(context, -1));
            assertThrows(IllegalArgumentException.class, () -> new OrderReadinessDrain(context, 60001));
            var calls = new AtomicInteger();
            new OrderReadinessDrain(context, 0, delay -> calls.incrementAndGet())
                    .onApplicationEvent(new ContextClosedEvent(context));
            assertEquals(0, calls.get());
        }
    }

    @Test
    void interruptedClosePreservesTheInterrupt() {
        try (var context = new GenericApplicationContext()) {
            context.refresh();
            var drain = new OrderReadinessDrain(context, 500, delay -> {
                throw new InterruptedException();
            });
            try {
                drain.onApplicationEvent(new ContextClosedEvent(context));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }
}
