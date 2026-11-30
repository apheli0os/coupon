package com.mall.order.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OrderCommitMetricsTest {
    @Test
    void invalidProducerClocksDoNotCountAsZeroLatency() {
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new OrderCommitMetrics(registry);
            long received = System.currentTimeMillis();
            long started = System.nanoTime() - 1_000_000;
            metrics.record(received - 250, received, started);
            metrics.record(null, received, started);
            metrics.record(0L, received, started);
            metrics.record(received + 60_000, received, started);
            assertEquals(4, registry.get("mall.order.committed").counter().count());
            assertEquals(4, registry.get("mall.order.consumer.to.commit").timer().count());
            assertEquals(1, registry.get("mall.order.send.to.commit").timer().count());
            var transport = registry.get("mall.order.send.to.consumer").timer();
            assertEquals(1, transport.count());
            assertEquals(250, transport.totalTime(TimeUnit.MILLISECONDS), 0.01);
        } finally {
            registry.close();
        }
    }
}
