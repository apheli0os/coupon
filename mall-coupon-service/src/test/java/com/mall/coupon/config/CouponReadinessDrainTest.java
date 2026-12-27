package com.mall.coupon.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.availability.ApplicationAvailabilityBean;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.support.GenericApplicationContext;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CouponReadinessDrainTest {
    @Test
    void refusesRoutingWhileTheIssuerIsStillActiveAndRunsOnce() {
        try (var context = new GenericApplicationContext()) {
            var state = new ApplicationAvailabilityBean();
            var calls = new ArrayList<Long>();
            var drain = new CouponReadinessDrain(context, 3500, wait -> {
                assertEquals(ReadinessState.REFUSING_TRAFFIC, state.getReadinessState());
                assertTrue(context.isActive());
                calls.add(wait);
            });
            context.addApplicationListener(state);
            context.addApplicationListener(drain);
            context.refresh();
            AvailabilityChangeEvent.publish(context, ReadinessState.ACCEPTING_TRAFFIC);
            assertEquals(ReadinessState.ACCEPTING_TRAFFIC, state.getReadinessState());
            context.close();
            drain.onApplicationEvent(new ContextClosedEvent(context));
            assertEquals(List.of(3500L), calls);
        }
    }

    @Test
    void enforcesBoundedShutdown() {
        try (var context = new GenericApplicationContext()) {
            var disabled = new CouponReadinessDrain(context, 0);
            assertEquals(org.springframework.core.Ordered.HIGHEST_PRECEDENCE, disabled.getOrder());
            disabled.onApplicationEvent(new ContextClosedEvent(context));
            assertThrows(IllegalArgumentException.class, () -> new CouponReadinessDrain(context, -1));
            assertThrows(IllegalArgumentException.class, () -> new CouponReadinessDrain(context, 60001));
        }
    }
}
