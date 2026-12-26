package com.mall.order.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(name = "mall.order.readiness-drain-ms")
public final class OrderReadinessDrain implements ApplicationListener<ContextClosedEvent>, Ordered {
    private final ApplicationContext context;
    private final long delay;
    private final Pause pause;
    private final AtomicBoolean draining = new AtomicBoolean();

    @FunctionalInterface
    interface Pause {
        void waitFor(long millis) throws InterruptedException;
    }

    @Autowired
    public OrderReadinessDrain(ApplicationContext context, @Value("${mall.order.readiness-drain-ms}") long delay) {
        this(context, delay, Thread::sleep);
    }

    OrderReadinessDrain(ApplicationContext context, long delay, Pause pause) {
        if (delay < 0 || delay > 60000L) {
            throw new IllegalArgumentException("Order readiness drain must be between 0 and 60000 ms");
        }
        this.context = context;
        this.delay = delay;
        this.pause = pause;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        if (event.getApplicationContext() != context || delay == 0 || !draining.compareAndSet(false, true)) {
            return;
        }
        AvailabilityChangeEvent.publish(context, ReadinessState.REFUSING_TRAFFIC);
        try {
            pause.waitFor(delay);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
