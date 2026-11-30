package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaBacklogGuardTest {
    private final Admin admin = mock(Admin.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final AtomicLong committed = new AtomicLong(4);

    @Test
    void oldOffsetsCloseAdmissionsUntilThreeFreshSamplesEvenAfterBrokerErrors() {
        String topic = "orders";
        broker(topic, "orders-group");
        KafkaBacklogGuard guard = guard(topic, "orders-group");
        try {
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(6, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
            assertEquals(6, metrics.get("mall.gateway.adaptive.kafka.partition.lag").tag("partition", "0").gauge().value());
            committed.set(10);
            guard.refresh();
            guard.refresh();
            assertFalse(guard.admitting());
            guard.refresh();
            assertTrue(guard.admitting());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.admitting").gauge().value());
            when(admin.describeTopics(List.of(topic))).thenThrow(new IllegalStateException("broker unavailable"));
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.sample.errors").counter().count());
        } finally {
            guard.close();
            metrics.close();
        }
        verify(admin).close(Duration.ofSeconds(1));
    }

    @Test
    void legacyMonitoringUsesRetainedOffsetsAndCanRetryAfterMetadataFailure() {
        String topic = "seckill-topic";
        String group = "order-seckill-consumer-group";
        broker(topic, group);
        KafkaBacklogGuard guard = guard("orders", "orders-group");
        try {
            committed.set(-1);
            guard.refreshLegacyLag();
            var gauge = metrics.get("mall.gateway.kafka.legacy.lag").tag("group", group).gauge();
            assertEquals(7, gauge.value());
            var metadata = admin.describeTopics(List.of(topic));
            when(admin.describeTopics(List.of(topic))).thenThrow(new IllegalStateException("metadata unavailable")).thenReturn(metadata);
            guard.refreshLegacyLag();
            assertEquals(-1, gauge.value());
            committed.set(10);
            guard.refreshLegacyLag();
            assertEquals(0, gauge.value());
            assertFalse(guard.admitting());
        } finally {
            guard.close();
            metrics.close();
        }
    }

    private KafkaBacklogGuard guard(String topic, String group) {
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            return new KafkaBacklogGuard("localhost:1", topic, group, Duration.ofMillis(750), Duration.ofSeconds(10), metrics);
        }
    }

    private void broker(String topic, String group) {
        var partition = new TopicPartition(topic, 0);
        var description = new TopicDescription(topic, false, List.of(new TopicPartitionInfo(0, null, List.of(), List.of())));
        var topics = mock(DescribeTopicsResult.class);
        when(topics.topicNameValues()).thenReturn(Map.of(topic, KafkaFuture.completedFuture(description)));
        when(admin.describeTopics(List.of(topic))).thenReturn(topics);
        var offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenAnswer(call -> KafkaFuture.completedFuture(committed.get() < 0
                ? Map.of() : Map.of(partition, new OffsetAndMetadata(committed.get()))));
        when(admin.listConsumerGroupOffsets(group)).thenReturn(offsets);
        when(admin.listOffsets(anyMap())).thenAnswer(call -> {
            Map<TopicPartition, OffsetSpec> request = call.getArgument(0);
            OffsetSpec spec = request.get(partition);
            long offset = spec instanceof OffsetSpec.EarliestSpec ? 3 : spec instanceof OffsetSpec.LatestSpec ? 10 : 8;
            var result = new ListOffsetsResultInfo(offset, 0, Optional.empty());
            return new ListOffsetsResult(Map.of(partition, KafkaFuture.completedFuture(result)));
        });
    }
}
