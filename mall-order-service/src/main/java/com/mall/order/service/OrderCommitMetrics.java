package com.mall.order.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Component
public class OrderCommitMetrics {

    private final Counter committed;
    private final Timer elapsed;
    private final Timer untilConsumer;
    private final Timer processing;

    public OrderCommitMetrics(MeterRegistry registry) {
        committed = registry.counter("mall.order.committed");
        elapsed = timer(registry, "mall.order.send.to.commit");
        untilConsumer = timer(registry, "mall.order.send.to.consumer");
        processing = timer(registry, "mall.order.consumer.to.commit");
    }

    private Timer timer(MeterRegistry registry, String name) {
        return Timer.builder(name)
                .serviceLevelObjectives(Duration.ofMillis(5), Duration.ofMillis(10), Duration.ofMillis(25),
                        Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250),
                        Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(2),
                        Duration.ofSeconds(4), Duration.ofSeconds(8), Duration.ofSeconds(16))
                .register(registry);
    }

    public void record(Long sentAt, long receivedMillis, long startedNanos) {
        committed.increment();
        processing.record(System.nanoTime() - startedNanos, TimeUnit.NANOSECONDS);
        if (sentAt != null && sentAt > 0 && sentAt <= receivedMillis) {
            untilConsumer.record(receivedMillis - sentAt, TimeUnit.MILLISECONDS);
        }
        long now = System.currentTimeMillis();
        if (sentAt != null && sentAt > 0 && sentAt <= now) {
            elapsed.record(now - sentAt, TimeUnit.MILLISECONDS);
        }
    }
}
