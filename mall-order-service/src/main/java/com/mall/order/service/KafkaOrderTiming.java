package com.mall.order.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public final class KafkaOrderTiming {
    private static final String PREFIX = "mall.order.kafka_durable.";
    private final Timer createdAge;
    private final Timer appendedAge;
    private final Timer committed;
    private final Counter missing;
    private final Counter future;

    public KafkaOrderTiming(MeterRegistry registry) {
        createdAge = timer(registry, "record.to.listener", "clock", "create");
        appendedAge = timer(registry, "record.to.listener", "clock", "append");
        committed = timer(registry, "listener.to.commit");
        missing = counter(registry, "missing");
        future = counter(registry, "future");
    }

    private static Timer timer(MeterRegistry registry, String name, String... tags) {
        if (registry == null) {
            return null;
        }
        try {
            return Timer.builder(PREFIX + name).tags(tags)
                    .serviceLevelObjectives(Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofMillis(250),
                            Duration.ofMillis(500), Duration.ofMillis(750), Duration.ofSeconds(1), Duration.ofSeconds(3))
                    .register(registry);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static Counter counter(MeterRegistry registry, String reason) {
        if (registry == null) {
            return null;
        }
        try {
            return registry.counter(PREFIX + "record.clock.invalid", "reason", reason);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    public Delivery start() {
        return new Delivery(this, System.nanoTime(), System.currentTimeMillis());
    }

    public static final class Delivery {
        private final KafkaOrderTiming timers;
        private final long started;
        private final long received;

        Delivery(KafkaOrderTiming timers, long started, long received) {
            this.timers = timers;
            this.started = started;
            this.received = received;
        }

        public void arrived(ConsumerRecord<?, ?> record) {
            try {
                if (record == null || record.timestamp() < 0 || record.timestampType() == null
                        || record.timestampType() == TimestampType.NO_TIMESTAMP_TYPE) {
                    if (timers.missing != null) {
                        timers.missing.increment();
                    }
                } else if (record.timestamp() > received) {
                    if (timers.future != null) {
                        timers.future.increment();
                    }
                } else {
                    Timer age = record.timestampType() == TimestampType.LOG_APPEND_TIME ? timers.appendedAge : timers.createdAge;
                    if (age != null) {
                        age.record(received - record.timestamp(), TimeUnit.MILLISECONDS);
                    }
                }
            } catch (RuntimeException ignored) {
            }
        }

        void committed(int orders) {
            if (timers.committed == null) {
                return;
            }
            long elapsed = System.nanoTime() - started;
            try {
                for (int i = 0; i < orders; i++) {
                    timers.committed.record(elapsed, TimeUnit.NANOSECONDS);
                }
            } catch (RuntimeException ignored) {
            }
        }
    }
}
