package com.mall.order.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

class KafkaOrderTimingTest {
    @Test
    void separatesTimestampSourcesAndOmitsClockErrorsInsteadOfRecordingZero() {
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            var timing = new KafkaOrderTiming(registry);
            var delivery = new KafkaOrderTiming.Delivery(timing, System.nanoTime(), 2000);
            delivery.arrived(record(1100, TimestampType.CREATE_TIME));
            delivery.arrived(record(1900, TimestampType.LOG_APPEND_TIME));
            delivery.arrived(record(2120, TimestampType.CREATE_TIME));
            delivery.arrived(record(-1, TimestampType.NO_TIMESTAMP_TYPE));
            delivery.committed(2);
            var name = "mall.order.kafka_durable.record.to.listener";
            var created = registry.get(name).tag("clock", "create").timer();
            var appended = registry.get(name).tag("clock", "append").timer();
            assertThat(created.count()).isOne();
            assertThat(created.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(900);
            assertThat(appended.count()).isOne();
            assertThat(appended.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(100);
            for (String reason : new String[]{"missing", "future"}) {
                assertThat(registry.get("mall.order.kafka_durable.record.clock.invalid").tag("reason", reason)
                        .counter().count()).isEqualTo(1);
            }
            assertThat(registry.get("mall.order.kafka_durable.listener.to.commit").timer().count()).isEqualTo(2);
            assertThat(registry.scrape()).contains("mall_order_kafka_durable_record_to_listener_seconds_bucket",
                    "mall_order_kafka_durable_listener_to_commit_seconds_count", "mall_order_kafka_durable_record_clock_invalid_total")
                    .doesNotContain("private-key", "private-value", "private-topic");
        } finally {
            registry.close();
        }
    }

    @Test
    void aRegistryRejectingAllMetersDoesNotBreakDelivery() {
        var registry = mock(MeterRegistry.class, withSettings().defaultAnswer(invocation -> {
            throw new IllegalStateException("unavailable");
        }));
        var delivery = new KafkaOrderTiming(registry).start();
        delivery.arrived(record(2, TimestampType.CREATE_TIME));
        delivery.arrived(null);
        delivery.committed(2);
    }

    private static ConsumerRecord<String, String> record(long millis, TimestampType timestampType) {
        return new ConsumerRecord<>("private-topic", 0, 1, millis, timestampType,
                1, 1, "private-key", "private-value", new RecordHeaders(), Optional.empty());
    }
}
