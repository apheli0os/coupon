package com.mall.gateway.filter;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import java.lang.reflect.Constructor;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaBacklogGuardTest {
    private static final String SQL = "seckill-admission-v2";
    private static final String ORDERS = "order-admission-v2-group";
    private static final String SALES = "seckill-sold-counter-group";
    private static final String CREATED = "seckill-created-v2";
    private static final String LEGACY_CREATED = "seckill-order-created-topic";
    private final Map<String, ConsumerGroupDescription> owners = new HashMap<>();
    private final AtomicLong confirmed = new AtomicLong(10);
    private final AtomicLong peerOrders = new AtomicLong(10);
    private final AtomicLong peerSales = new AtomicLong(10);
    private final Admin admin = mock(Admin.class);
    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private Duration readDelay = Duration.ZERO;
    private final AtomicLong committed = new AtomicLong(4);
    private long hardBoundary = 8;
    private boolean previousTimestampRead;

    private KafkaBacklogGuard policyGuard(String mode) {
        return policyGuard(mode, false);
    }

    private KafkaBacklogGuard policyGuard(String mode, boolean peer) {
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            return new KafkaBacklogGuard("localhost:1", SQL, ORDERS, Duration.ofMillis(750), Duration.ofSeconds(10),
                    "sql-durable", peer, metrics, mode, Duration.ofSeconds(3), 50);
        }
    }

    @Test
    void allAdminRequestsShareOneDeadlineAndCannotRestartAnExpiredSample() throws Exception {
        var complete = KafkaFuture.completedFuture(7L);
        assertEquals(7L, KafkaDeliveryMonitor.await(complete, System.nanoTime() + Duration.ofSeconds(1).toNanos()));
        assertThrows(java.util.concurrent.TimeoutException.class,
                () -> KafkaDeliveryMonitor.await(complete, System.nanoTime() - 1));
        var stalled = new org.apache.kafka.common.internals.KafkaFutureImpl<Long>();
        assertThrows(java.util.concurrent.TimeoutException.class,
                () -> KafkaDeliveryMonitor.await(stalled, System.nanoTime() + Duration.ofMillis(2).toNanos()));
    }

    @Test
    void observationExpiringDuringRefreshCannotSupplyThePreviousHealthStreak() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("strict");
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        clock.add(Duration.ofSeconds(9));
        readDelay = Duration.ofSeconds(2);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(2000, metrics.get("mall.gateway.adaptive.kafka.sample.age.ms").gauge().value());
        readDelay = Duration.ZERO;
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void aReadThatOutlivesItsOwnDeadlineDoesNotPublishZeroLagOrPermitRecovery() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("progressive");
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        readDelay = Duration.ofMillis(10001);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "stale").counter().count());
        assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.partition.lag").tag("partition", "0").gauge().value());
        assertEquals(-1, value("lag", ORDERS));
        assertEquals(0, value("ready", SALES));
        readDelay = Duration.ZERO;
        guard.refresh();
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void observationCompletingAtTheExactDeadlinePreservesContinuity() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("strict");
        guard.refresh();
        guard.refresh();
        clock.add(Duration.ofSeconds(9));
        readDelay = Duration.ofSeconds(1);
        guard.refresh();
        assertTrue(guard.admitting());
        assertEquals(1000, metrics.get("mall.gateway.adaptive.kafka.sample.age.ms").gauge().value());
        guard.close();
    }

    @Test
    void expiredHistoryCannotAuthorizeAProgressiveProbeOnTheFirstReplacementSample() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("progressive");
        refreshThreeTimes(guard);
        clock.add(Duration.ofSeconds(9));
        readDelay = Duration.ofSeconds(2);
        committed.set(6);
        hardBoundary = 3;
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        committed.set(10);
        readDelay = Duration.ZERO;
        guard.refresh();
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void anUnassignedZeroLagPeerCannotHideTheCoveredGroupsRealLag() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("shadow", true);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        committed.set(6);
        hardBoundary = 3;
        owners.put(ORDERS + "-peer", membership(ORDERS + "-peer", SQL, ConsumerGroupState.PREPARING_REBALANCE, 0));
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(4, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "order_overdue").counter().count());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.probes").tag("decision", "allow").counter().count());
        assertEquals(0, value("covered", ORDERS + "-peer"));
        assertEquals(1, value("covered", ORDERS));
        owners.put(ORDERS, membership(ORDERS, SQL, ConsumerGroupState.STABLE));
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        guard.close();
    }

    @Test
    void shadowCountsPotentialProbesWithoutOpeningTheOldGate() {
        broker(SQL, ORDERS);
        committed.set(10);
        hardBoundary = 3;
        var guard = policyGuard("shadow");
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        committed.set(6);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.probes").tag("decision", "allow").counter().count());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "order_overdue").counter().count());
        assertEquals(50, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        guard.close();
    }

    @Test
    void progressiveModeProtectsBothLanesAndDoesNotProbeAfterCoverageLoss() {
        broker(SQL, ORDERS);
        committed.set(10);
        hardBoundary = 3;
        var guard = policyGuard("progressive");
        refreshThreeTimes(guard);
        committed.set(6);
        guard.refresh();
        assertTrue(guard.admitting());
        guard.refresh();
        assertEquals(25, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        confirmed.set(4);
        hardBoundary = 5;
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        confirmed.set(10);
        committed.set(10);
        guard.refresh();
        assertEquals(25, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        owners.remove(SALES);
        guard.refresh();
        assertFalse(guard.admitting());
        owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.STABLE, 0, 1));
        guard.refresh();
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void invalidThresholdsAndPoliciesAreRejectedBeforeConnecting() {
        assertThrows(IllegalArgumentException.class, () -> policyGuard("bypass"));
        assertThrows(IllegalArgumentException.class, () -> new KafkaBacklogGuard("localhost:1", SQL, ORDERS,
                Duration.ofMillis(750), Duration.ofSeconds(10), "sql-durable", false, metrics,
                "progressive", Duration.ofMillis(750), 50));
    }

    @Test
    void springPolicyDefaultsToProgressiveWhileLegacyConstructorStaysStrict() {
        Constructor<?> autowired = null;
        for (Constructor<?> constructor : KafkaBacklogGuard.class.getDeclaredConstructors()) {
            if (constructor.isAnnotationPresent(Autowired.class)) {
                autowired = constructor;
            }
        }
        assertTrue(autowired != null);
        Value value = autowired.getParameters()[8].getAnnotation(Value.class);
        assertEquals("${mall.gateway.adaptive.kafka.policy:progressive}", value.value());
        broker(SQL, ORDERS);
        committed.set(10);
        hardBoundary = 3;
        var guard = guard(SQL, ORDERS);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        committed.set(6);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.probes").tag("decision", "allow").counter().count());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        guard.close();
    }

    @Test
    void sampleTimestampInTheFutureIsTreatedAsStaleAndBlocksAdmission() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = policyGuard("progressive");
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        clock.add(Duration.ofSeconds(-1));
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "stale").counter().count());
        clock.add(Duration.ofSeconds(1));
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void staleGapDuringRefreshResetsCandidateAndRequiresThreeFreshSamples() {
        broker(SQL, ORDERS);
        committed.set(10);
        hardBoundary = 3;
        var guard = policyGuard("progressive");
        refreshThreeTimes(guard);
        committed.set(6);
        guard.refresh();
        assertEquals(50, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        clock.add(Duration.ofSeconds(11));
        committed.set(10);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void oldOffsetsCloseAdmissionsUntilThreeFreshSamplesEvenAfterBrokerErrors() {
        String topic = "orders";
        broker(topic, "orders-group");
        KafkaBacklogGuard guard = guard(topic, "orders-group");
        try {
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(6, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
            assertEquals(0, metrics.get("mall.gateway.adaptive.kafka.admitting").gauge().value());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "order_overdue").counter().count());
            assertEquals(6, metrics.get("mall.gateway.adaptive.kafka.partition.lag").tag("partition", "0").gauge().value());
            committed.set(10);
            guard.refresh();
            guard.refresh();
            assertFalse(guard.admitting());
            guard.refresh();
            assertTrue(guard.admitting());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.admitting").gauge().value());
            when(admin.describeTopics(List.of(topic, LEGACY_CREATED))).thenThrow(new IllegalStateException("broker unavailable"));
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
            assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.partition.lag").tag("partition", "0").gauge().value());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.sample.errors").counter().count());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "unavailable").counter().count());
            assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "recovering").counter().count());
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

    @Test
    void sharedAdmissionModeSelectsTheDurableConsumerWithoutBenchmarkOverrides() {
        String topic = "seckill-admission-v2";
        String group = "order-admission-v2-group";
        broker(topic, group);
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            var guard = new KafkaBacklogGuard("localhost:1", "", "", Duration.ofMillis(750), Duration.ofSeconds(10), "sql-durable", false, metrics);
            try {
                guard.refresh();
                verify(admin).describeTopics(List.of(topic, CREATED));
                verify(admin).listConsumerGroupOffsets(group);
                assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.source").tag("topic", topic).tag("group", group).gauge().value());
            } finally {
                guard.close();
                metrics.close();
            }
        }
    }

    @Test
    void kafkaDurableAdmissionModeSelectsDedicatedTopicAndGroup() {
        String topic = "seckill-kafka-durable-v1";
        String group = "order-kafka-durable-v1-group";
        broker(topic, group);
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            var guard = new KafkaBacklogGuard("localhost:1", "", "", Duration.ofMillis(750), Duration.ofSeconds(10), "redis-kafka-durable", false, metrics);
            try {
                guard.refresh();
                verify(admin).describeTopics(List.of(topic, LEGACY_CREATED));
                verify(admin).listConsumerGroupOffsets(group);
                assertEquals(1, metrics.get("mall.gateway.adaptive.kafka.source").tag("topic", topic).tag("group", group).gauge().value());
            } finally {
                guard.close();
                metrics.close();
            }
        }
    }

    @Test
    void kafkaDurableAdmissionModeRejectsMismatchedTopicOrGroup() {
        assertThrows(IllegalArgumentException.class, () -> new KafkaBacklogGuard(
                "localhost:1", "wrong-topic", "", Duration.ofMillis(750), Duration.ofSeconds(10),
                "redis-kafka-durable", false, metrics));
        assertThrows(IllegalArgumentException.class, () -> new KafkaBacklogGuard(
                "localhost:1", "", "wrong-group", Duration.ofMillis(750), Duration.ofSeconds(10),
                "redis-kafka-durable", false, metrics));
    }

    @Test
    void emptyOrderLagCannotOpenTrafficUntilBothStagesOwnEveryPartition() {
        broker(SQL, ORDERS);
        committed.set(10);
        var guard = guard(SQL, ORDERS);
        owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.EMPTY));
        refreshThreeTimes(guard);
        assertFalse(guard.admitting());
        assertEquals(0, value("covered", SALES));
        owners.put(SALES, membership(SALES, LEGACY_CREATED, ConsumerGroupState.STABLE, 0, 1));
        refreshThreeTimes(guard);
        assertFalse(guard.admitting());
        owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.STABLE, 0));
        refreshThreeTimes(guard);
        assertFalse(guard.admitting());
        owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.STABLE, 0, 1, 2));
        guard.refresh();
        guard.refresh();
        assertFalse(guard.admitting());
        guard.refresh();
        assertTrue(guard.admitting());
        assertEquals(1, value("covered", SALES));
        owners.put(ORDERS, membership(ORDERS, SQL, ConsumerGroupState.PREPARING_REBALANCE, 0));
        guard.refresh();
        assertFalse(guard.admitting());
        guard.close();
    }

    @Test
    void oneFullyCurrentGroupIsRequiredAtEachStageAndStaleSalesAreStillBlocked() {
        broker(SQL, ORDERS);
        var guard = guard(SQL, ORDERS, true);
        peerSales.set(4);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        assertEquals(0, value("ready", ORDERS));
        assertEquals(1, value("ready", ORDERS + "-peer"));
        assertEquals(1, value("ready", SALES));
        assertEquals(0, value("ready", SALES + "-peer"));
        confirmed.set(5);
        guard.refresh();
        assertFalse(guard.admitting());
        peerSales.set(10);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        peerOrders.set(4);
        guard.refresh();
        assertFalse(guard.admitting());
        committed.set(10);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        guard.close();
    }

    @Test
    void aFailedGroupReadDoesNotMaskTheOtherGroupButNoProofMeansNoAdmission() {
        broker(SQL, ORDERS);
        var guard = guard(SQL, ORDERS, true);
        owners.remove(ORDERS);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        assertEquals(-1, value("lag", ORDERS));
        assertEquals(3, metrics.get("mall.gateway.delivery.sample.errors").tag("group", ORDERS).counter().count());
        owners.remove(ORDERS + "-peer");
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        guard.close();
    }

    @Test
    void noPeerCanAuthorizeAProvisionalOrCustomOrderStream() {
        assertThrows(IllegalArgumentException.class, () -> guard("seckill-topic", "order-seckill-consumer-group", true));
        assertThrows(IllegalArgumentException.class, () -> new KafkaBacklogGuard("localhost:1", SQL, ORDERS,
                Duration.ofMillis(750), Duration.ofSeconds(10), "redis-sharded", true, metrics));
    }

    @Test
    void truncatedOffsetsCannotSupplyTheOnlyHealthyEvidence() {
        broker(SQL, ORDERS);
        var guard = guard(SQL, ORDERS, true);
        committed.set(11);
        peerOrders.set(4);
        refreshThreeTimes(guard);
        assertFalse(guard.admitting());
        assertEquals(-1, value("lag", ORDERS));
        peerOrders.set(10);
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        confirmed.set(2);
        peerSales.set(11);
        guard.refresh();
        assertFalse(guard.admitting());
        guard.close();
    }

    private double value(String metric, String group) {
        return metrics.get("mall.gateway.delivery." + metric).tag("group", group).gauge().value();
    }

    private static void refreshThreeTimes(KafkaBacklogGuard guard) {
        for (int i = 0; i < 3; i++) {
            guard.refresh();
        }
    }

    private KafkaBacklogGuard guard(String topic, String group) {
        return guard(topic, group, false);
    }

    private KafkaBacklogGuard guard(String topic, String group, boolean peer) {
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            return new KafkaBacklogGuard("localhost:1", topic, group, Duration.ofMillis(750), Duration.ofSeconds(10),
                    SQL.equals(topic) ? "sql-durable" : "redis-sharded", peer, metrics);
        }
    }

    private ConsumerGroupDescription membership(String group, String topic, ConsumerGroupState state, int... partitions) {
        var members = new java.util.ArrayList<MemberDescription>();
        for (int part : partitions) {
            var assignment = new MemberAssignment(Set.of(new TopicPartition(topic, part)));
            members.add(new MemberDescription("member-" + part, "client", "host", assignment));
        }
        return new ConsumerGroupDescription(group, false, members, "range", state, null);
    }

    private void broker(String topic, String group) {
        String creation = SQL.equals(topic) ? CREATED : LEGACY_CREATED;
        var description = new TopicDescription(topic, false, List.of(new TopicPartitionInfo(0, null, List.of(), List.of())));
        var created = new TopicDescription(creation, false, List.of(new TopicPartitionInfo(0, null, List.of(), List.of()),
                new TopicPartitionInfo(1, null, List.of(), List.of())));
        var topics = mock(DescribeTopicsResult.class);
        when(topics.topicNameValues()).thenReturn(Map.of(topic, KafkaFuture.completedFuture(description),
                creation, KafkaFuture.completedFuture(created)));
        when(admin.describeTopics(List.of(topic))).thenReturn(topics);
        when(admin.describeTopics(List.of(topic, creation))).thenReturn(topics);
        group(topic, group, committed, 0);
        group(creation, SALES, confirmed, 0, 1);
        group(topic, group + "-peer", peerOrders, 0);
        group(creation, SALES + "-peer", peerSales, 0, 1);
        when(admin.describeConsumerGroups(anyCollection())).thenAnswer(call -> {
            Map<String, KafkaFuture<ConsumerGroupDescription>> result = new HashMap<>();
            for (String name : call.<List<String>>getArgument(0)) {
                if (owners.containsKey(name)) {
                    result.put(name, KafkaFuture.completedFuture(owners.get(name)));
                } else {
                    var missing = new org.apache.kafka.common.internals.KafkaFutureImpl<ConsumerGroupDescription>();
                    missing.completeExceptionally(new IllegalStateException("unavailable group"));
                    result.put(name, missing);
                }
            }
            return new DescribeConsumerGroupsResult(result);
        });
        when(admin.listOffsets(anyMap())).thenAnswer(call -> {
            Map<TopicPartition, OffsetSpec> request = call.getArgument(0);
            if (request.values().iterator().next() instanceof OffsetSpec.EarliestSpec && !readDelay.isZero()) {
                clock.add(readDelay);
            }
            boolean timestampRead = request.values().iterator().next() instanceof OffsetSpec.TimestampSpec;
            boolean hardRead = timestampRead && previousTimestampRead;
            previousTimestampRead = timestampRead;
            var results = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResultInfo>>();
            request.forEach((partition, spec) -> {
                long offset = spec instanceof OffsetSpec.EarliestSpec ? 3 : spec instanceof OffsetSpec.LatestSpec ? 10 : 8;
                if (hardRead) {
                    offset = hardBoundary;
                }
                results.put(partition, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offset, 0, Optional.empty())));
            });
            return new ListOffsetsResult(results);
        });
    }

    private void group(String topic, String group, AtomicLong position, int... partitions) {
        owners.put(group, membership(group, topic, ConsumerGroupState.STABLE, partitions));
        var offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenAnswer(call -> {
            var result = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (int part : partitions) {
                if (position.get() >= 0) {
                    result.put(new TopicPartition(topic, part), new OffsetAndMetadata(position.get()));
                }
            }
            return KafkaFuture.completedFuture(result);
        });
        when(admin.listConsumerGroupOffsets(group)).thenReturn(offsets);
    }
}
