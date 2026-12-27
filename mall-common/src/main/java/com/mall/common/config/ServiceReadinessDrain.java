package com.mall.common.config;

import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.Ordered;

import java.util.concurrent.atomic.AtomicBoolean;

public final class ServiceReadinessDrain implements ApplicationListener<ContextClosedEvent>, Ordered {
    private final ApplicationContext context;
    private final long delay;
    private final Pause pause;
    private final AtomicBoolean draining = new AtomicBoolean();

    @FunctionalInterface
    public interface Pause {
        void waitFor(long millis) throws InterruptedException;
    }

    public ServiceReadinessDrain(ApplicationContext context, long delay, Pause pause) {
        if (delay < 0 || delay > 60000L) {
            throw new IllegalArgumentException("Readiness drain must be between 0 and 60000 ms");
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
