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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaBacklogGuardTest {
    private static final String SQL = "seckill-admission-v2";
    private static final String ORDERS = "order-admission-v2-group";
    private static final String SALES = "seckill-sold-counter-group";
    private static final String CREATED = "seckill-created-v2";
    private static final String LEGACY_CREATED = "seckill-order-created-topic";
    private final Map<String, ConsumerGroupDescription> owners = new ConcurrentHashMap<>();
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

    @Test
    void springSalesPolicyDefaultsToEnforceAndInvalidOrSecondClientFailureCleansUp() {
        Constructor<?> autowired = null;
        for (Constructor<?> constructor : KafkaBacklogGuard.class.getDeclaredConstructors()) {
            if (constructor.isAnnotationPresent(Autowired.class)) {
                autowired = constructor;
            }
        }
        assertTrue(autowired != null);
        Value salesValue = autowired.getParameters()[11].getAnnotation(Value.class);
        assertEquals("${mall.gateway.adaptive.kafka.sales-policy:enforce}", salesValue.value());

        try (var factory = mockStatic(Admin.class)) {
            assertThrows(IllegalArgumentException.class, () -> new KafkaBacklogGuard("localhost:1", SQL, ORDERS,
                    Duration.ofMillis(750), Duration.ofSeconds(10), "sql-durable", false, metrics,
                    "progressive", Duration.ofSeconds(3), 50, "bypass"));
            factory.verifyNoInteractions();
        }

        Admin firstClient = mock(Admin.class);
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap()))
                    .thenReturn(firstClient)
                    .thenThrow(new IllegalStateException("sales admin failed"));
            assertThrows(IllegalStateException.class, () -> new KafkaBacklogGuard("localhost:1", SQL, ORDERS,
                    Duration.ofMillis(750), Duration.ofSeconds(10), "sql-durable", false, metrics,
                    "progressive", Duration.ofSeconds(3), 50, "observe"));
        }
        verify(firstClient).close(Duration.ofSeconds(1));
    }

    @Test
    void observeSalesPolicyAdmitsHealthyOrdersAcrossSalesLagCoverageLossMissingGroupAndQueryFailure() {
        Admin orderAdmin = mock(Admin.class);
        Admin salesAdmin = mock(Admin.class);
        stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
        committed.set(10);
        confirmed.set(4);
        var guard = observeGuard(orderAdmin, salesAdmin, "progressive", Duration.ofSeconds(10));
        try {
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.sales.policy").tag("mode", "observe").gauge().value());
            refreshThreeTimes(guard);
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(1.0, value("covered", SALES));
            assertEquals(0.0, value("ready", SALES));
            assertEquals(12.0, value("lag", SALES));
            assertEquals(0.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "sales_overdue").counter().count());

            owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.EMPTY));
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(0.0, value("covered", SALES));
            assertEquals(0.0, value("ready", SALES));
            assertEquals(0.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "sales_uncovered").counter().count());

            owners.put(SALES, membership(SALES, CREATED, ConsumerGroupState.STABLE, 0));
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(0.0, value("covered", SALES));
            assertEquals(0.0, value("ready", SALES));

            owners.remove(SALES);
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(-1.0, value("lag", SALES));
            assertEquals(0.0, value("covered", SALES));
            assertEquals(1.0, salesErrors());

            doThrow(new IllegalStateException("sales broker down")).when(salesAdmin).describeTopics(List.of(CREATED));
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(-1.0, value("lag", SALES));
            assertEquals(2.0, salesErrors());
            assertEquals(0.0, metrics.get("mall.gateway.adaptive.kafka.sample.errors").counter().count());

            var emptySales = mock(DescribeTopicsResult.class);
            doReturn(Map.of(CREATED,
                    KafkaFuture.completedFuture(new TopicDescription(CREATED, false, List.of()))))
                    .when(emptySales).topicNameValues();
            doReturn(emptySales).when(salesAdmin).describeTopics(List.of(CREATED));
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(-1.0, value("lag", SALES));
            assertEquals(3.0, salesErrors());

            stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
            confirmed.set(10);
            guard.refresh();
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(1.0, value("covered", SALES));
            assertEquals(1.0, value("ready", SALES));
            assertEquals(0.0, value("lag", SALES));

            verify(orderAdmin, never()).describeTopics(List.of(CREATED));
            verify(orderAdmin, never()).describeTopics(List.of(SQL, CREATED));
            verify(salesAdmin, never()).describeTopics(List.of(SQL));
        } finally {
            guard.close();
        }
        verify(orderAdmin).close(Duration.ofSeconds(1));
        verify(salesAdmin).close(Duration.ofSeconds(1));
    }

    @Test
    void observeSalesPolicyRunsOffOrderThreadBoundsInFlightWorkAndInterruptsOnClose() throws Exception {
        Admin orderAdmin = mock(Admin.class);
        Admin salesAdmin = mock(Admin.class);
        stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
        committed.set(10);
        var entered = new CountDownLatch(1);
        var salesThread = new AtomicReference<String>();
        var salesCalls = new AtomicInteger();
        var stalled = new org.apache.kafka.common.internals.KafkaFutureImpl<TopicDescription>();
        var stalledResult = mock(DescribeTopicsResult.class);
        doReturn(Map.of(CREATED, stalled)).when(stalledResult).topicNameValues();
        doAnswer(call -> {
            salesThread.set(Thread.currentThread().getName());
            salesCalls.incrementAndGet();
            entered.countDown();
            return stalledResult;
        }).when(salesAdmin).describeTopics(List.of(CREATED));

        var guard = observeGuard(orderAdmin, salesAdmin, "progressive", Duration.ofSeconds(10));
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getName(), salesThread.get());
        assertEquals("kafka-sales-observer", salesThread.get());
        assertEquals(1, salesCalls.get());

        guard.close();
        awaitSalesIdle(guard);
        assertEquals(1.0, salesErrors());
        guard.refresh();
        assertEquals(1, salesCalls.get());
        verify(orderAdmin).close(Duration.ofSeconds(1));
        verify(salesAdmin).close(Duration.ofSeconds(1));
    }

    @Test
    void observeSalesPolicyMarksSalesUnknownOnExpirationAndTimeoutWithoutAffectingOrders() throws Exception {
        Admin orderAdmin = mock(Admin.class);
        Admin salesAdmin = mock(Admin.class);
        stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
        committed.set(10);
        confirmed.set(10);
        var guard = observeGuard(orderAdmin, salesAdmin, "progressive", Duration.ofSeconds(10));
        try {
            refreshThreeTimes(guard);
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertEquals(1.0, value("covered", SALES));
            assertEquals(1.0, value("ready", SALES));
            assertEquals(0.0, value("lag", SALES));

            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var salesTopicResult = salesAdmin.describeTopics(List.of(CREATED));
            doAnswer(call -> {
                entered.countDown();
                release.await(2, TimeUnit.SECONDS);
                return salesTopicResult;
            }).when(salesAdmin).describeTopics(List.of(CREATED));
            guard.refresh();
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            for (int i = 0; i < 3; i++) {
                clock.add(Duration.ofSeconds(4));
                guard.refresh();
                assertTrue(guard.admitting());
            }
            assertEquals(0.0, value("covered", SALES));
            assertEquals(0.0, value("ready", SALES));
            assertEquals(-1.0, value("lag", SALES));
            release.countDown();
            awaitSalesIdle(guard);
            assertEquals(0.0, value("ready", SALES));
            assertEquals(-1.0, value("lag", SALES));
            assertEquals(1.0, salesErrors());
        } finally {
            guard.close();
        }

        SimpleMeterRegistry timeoutMetrics = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        Admin fastOrderAdmin = mock(Admin.class);
        Admin slowSalesAdmin = mock(Admin.class);
        stubStageBroker(fastOrderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(slowSalesAdmin, CREATED, SALES, confirmed, 0, 1);
        var stalled = new org.apache.kafka.common.internals.KafkaFutureImpl<TopicDescription>();
        var stalledResult = mock(DescribeTopicsResult.class);
        doReturn(Map.of(CREATED, stalled)).when(stalledResult).topicNameValues();
        doReturn(stalledResult).when(slowSalesAdmin).describeTopics(List.of(CREATED));
        KafkaBacklogGuard timeoutGuard;
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(fastOrderAdmin, slowSalesAdmin);
            timeoutGuard = new KafkaBacklogGuard("localhost:1", SQL, ORDERS, Duration.ofMillis(20),
                    Duration.ofMillis(100), "sql-durable", false, timeoutMetrics,
                    "progressive", Duration.ofSeconds(3), 50, "observe");
        }
        try {
            refreshThreeTimes(timeoutGuard);
            assertTrue(timeoutGuard.admitting());
            awaitSalesIdle(timeoutGuard);
            assertEquals(0.0, timeoutMetrics.get("mall.gateway.delivery.covered").tag("group", SALES).gauge().value());
            assertEquals(0.0, timeoutMetrics.get("mall.gateway.delivery.ready").tag("group", SALES).gauge().value());
            assertEquals(-1.0, timeoutMetrics.get("mall.gateway.delivery.lag").tag("group", SALES).gauge().value());
            assertEquals(1.0, timeoutMetrics.get("mall.gateway.delivery.sample.errors")
                    .tag("stage", "sales").tag("group", SALES).counter().count());
            stubStageBroker(slowSalesAdmin, CREATED, SALES, confirmed, 0, 1);
            timeoutGuard.refresh();
            awaitSalesIdle(timeoutGuard);
            assertEquals(1.0, timeoutMetrics.get("mall.gateway.delivery.covered").tag("group", SALES).gauge().value());
            assertEquals(1.0, timeoutMetrics.get("mall.gateway.delivery.ready").tag("group", SALES).gauge().value());
            assertEquals(0.0, timeoutMetrics.get("mall.gateway.delivery.lag").tag("group", SALES).gauge().value());
        } finally {
            timeoutGuard.close();
            timeoutMetrics.close();
        }
    }

    @Test
    void observeSalesPolicyStillProtectsOrderBacklogCoverageStalenessErrorsAndRecovers() {
        Admin orderAdmin = mock(Admin.class);
        Admin salesAdmin = mock(Admin.class);
        stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
        committed.set(10);
        confirmed.set(10);
        hardBoundary = 3;
        var guard = observeGuard(orderAdmin, salesAdmin, "progressive", Duration.ofSeconds(10));
        try {
            refreshThreeTimes(guard);
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());

            committed.set(6);
            guard.refresh();
            assertEquals(50.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
            assertTrue(guard.admitting());
            guard.refresh();
            assertEquals(25.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
            committed.set(7);
            confirmed.set(4);
            guard.refresh();
            assertEquals(50.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());

            committed.set(4);
            hardBoundary = 5;
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(0.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());

            committed.set(10);
            guard.refresh();
            assertEquals(25.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
            guard.refresh();
            assertEquals(50.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());
            guard.refresh();
            assertTrue(guard.admitting());
            assertEquals(-1.0, metrics.get("mall.gateway.adaptive.kafka.candidate.qps").gauge().value());

            owners.put(ORDERS, membership(ORDERS, SQL, ConsumerGroupState.EMPTY));
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "order_uncovered").counter().count());
            owners.put(ORDERS, membership(ORDERS, SQL, ConsumerGroupState.STABLE, 0));
            guard.refresh();
            guard.refresh();
            assertFalse(guard.admitting());
            guard.refresh();
            assertTrue(guard.admitting());

            clock.add(Duration.ofSeconds(11));
            assertFalse(guard.admitting());
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "stale").counter().count());
            refreshThreeTimes(guard);
            assertTrue(guard.admitting());

            doThrow(new IllegalStateException("order broker down")).when(orderAdmin).describeTopics(List.of(SQL));
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(-1.0, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.sample.errors").counter().count());
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "unavailable").counter().count());

            stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
            guard.refresh();
            guard.refresh();
            assertFalse(guard.admitting());
            guard.refresh();
            assertTrue(guard.admitting());
            awaitSalesIdle(guard);
        } finally {
            guard.close();
        }
    }

    @Test
    void observeSalesPolicyInStrictModeProtectsOrdersWhileIgnoringSalesFaults() {
        Admin orderAdmin = mock(Admin.class);
        Admin salesAdmin = mock(Admin.class);
        stubStageBroker(orderAdmin, SQL, ORDERS, committed, 0);
        stubStageBroker(salesAdmin, CREATED, SALES, confirmed, 0, 1);
        committed.set(10);
        owners.remove(SALES);
        var guard = observeGuard(orderAdmin, salesAdmin, "strict", Duration.ofSeconds(10));
        try {
            refreshThreeTimes(guard);
            awaitSalesIdle(guard);
            assertTrue(guard.admitting());
            assertTrue(salesErrors() >= 1.0);

            committed.set(6);
            guard.refresh();
            assertFalse(guard.admitting());
            assertEquals(1.0, metrics.get("mall.gateway.adaptive.kafka.blocked").tag("reason", "order_overdue").counter().count());

            committed.set(10);
            guard.refresh();
            guard.refresh();
            assertFalse(guard.admitting());
            guard.refresh();
            assertTrue(guard.admitting());
            awaitSalesIdle(guard);
        } finally {
            guard.close();
        }
    }

    private static void awaitSalesIdle(KafkaBacklogGuard guard) {
        await().atMost(Duration.ofSeconds(2)).until(guard::salesIdle);
    }

    private double salesErrors() {
        var counter = metrics.find("mall.gateway.delivery.sample.errors").tag("stage", "sales").tag("group", SALES).counter();
        return counter == null ? 0.0 : counter.count();
    }

    private KafkaBacklogGuard observeGuard(Admin orderAdmin, Admin salesAdmin, String policy, Duration staleAfter) {
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(orderAdmin, salesAdmin);
            return new KafkaBacklogGuard("localhost:1", SQL, ORDERS, Duration.ofMillis(750), staleAfter,
                    "sql-durable", false, metrics, policy, Duration.ofSeconds(3), 50, "observe");
        }
    }

    private void stubStageBroker(Admin client, String topic, String group, AtomicLong position, int... partitions) {
        var infos = new java.util.ArrayList<TopicPartitionInfo>();
        for (int part : partitions) {
            infos.add(new TopicPartitionInfo(part, null, List.of(), List.of()));
        }
        var description = new TopicDescription(topic, false, infos);
        var topics = mock(DescribeTopicsResult.class);
        doReturn(Map.of(topic, KafkaFuture.completedFuture(description))).when(topics).topicNameValues();
        doReturn(topics).when(client).describeTopics(List.of(topic));
        owners.put(group, membership(group, topic, ConsumerGroupState.STABLE, partitions));
        var offsets = mock(ListConsumerGroupOffsetsResult.class);
        doAnswer(call -> {
            var result = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (int part : partitions) {
                if (position.get() >= 0) {
                    result.put(new TopicPartition(topic, part), new OffsetAndMetadata(position.get()));
                }
            }
            return KafkaFuture.completedFuture(result);
        }).when(offsets).partitionsToOffsetAndMetadata();
        doReturn(offsets).when(client).listConsumerGroupOffsets(group);
        doAnswer(call -> {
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
        }).when(client).describeConsumerGroups(anyCollection());
        var previousClientTimestamp = new AtomicBoolean();
        doAnswer(call -> {
            Map<TopicPartition, OffsetSpec> request = call.getArgument(0);
            boolean timestampRead = !request.isEmpty() && request.values().iterator().next() instanceof OffsetSpec.TimestampSpec;
            boolean hardRead = timestampRead && previousClientTimestamp.getAndSet(timestampRead);
            if (!timestampRead) {
                previousClientTimestamp.set(false);
            }
            var results = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResultInfo>>();
            request.forEach((partition, spec) -> {
                long offset = spec instanceof OffsetSpec.EarliestSpec ? 3 : spec instanceof OffsetSpec.LatestSpec ? 10 : 8;
                if (hardRead) {
                    offset = hardBoundary;
                }
                results.put(partition, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offset, 0, Optional.empty())));
            });
            return new ListOffsetsResult(results);
        }).when(client).listOffsets(anyMap());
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

    @Test
    void skipCaughtUpOffsetsAvoidsEarliestAndTimestampQueriesWhenCaughtUpAndQueriesOnlyLaggingPartitions() {
        broker(SQL, ORDERS);
        committed.set(10);
        confirmed.set(10);
        var earliestCalls = new AtomicInteger();
        var latestCalls = new AtomicInteger();
        var timestampCalls = new AtomicInteger();
        var queriedEarliest = new java.util.ArrayList<Set<TopicPartition>>();
        var queriedTimestamps = new java.util.ArrayList<Set<TopicPartition>>();
        when(admin.listOffsets(anyMap())).thenAnswer(call -> {
            Map<TopicPartition, OffsetSpec> request = call.getArgument(0);
            var spec = request.values().iterator().next();
            boolean timestampRead = spec instanceof OffsetSpec.TimestampSpec;
            boolean hardRead = timestampRead && previousTimestampRead;
            previousTimestampRead = timestampRead;
            if (spec instanceof OffsetSpec.EarliestSpec) {
                earliestCalls.incrementAndGet();
                queriedEarliest.add(Set.copyOf(request.keySet()));
            } else if (spec instanceof OffsetSpec.LatestSpec) {
                latestCalls.incrementAndGet();
            } else if (timestampRead) {
                timestampCalls.incrementAndGet();
                queriedTimestamps.add(Set.copyOf(request.keySet()));
            }
            var results = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResultInfo>>();
            request.forEach((partition, requested) -> {
                long offset = requested instanceof OffsetSpec.EarliestSpec ? 3
                        : requested instanceof OffsetSpec.LatestSpec ? 10 : 8;
                if (hardRead) {
                    offset = hardBoundary;
                }
                results.put(partition, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offset, 0, Optional.empty())));
            });
            return new ListOffsetsResult(results);
        });
        KafkaBacklogGuard guard;
        try (var factory = mockStatic(Admin.class)) {
            factory.when(() -> Admin.create(anyMap())).thenReturn(admin);
            guard = new KafkaBacklogGuard("localhost:1", SQL, ORDERS, Duration.ofMillis(750), Duration.ofSeconds(10),
                    "sql-durable", false, metrics, "progressive", Duration.ofSeconds(3), 50, "enforce", true);
        }
        assertEquals(1.0, metrics.get("mall.gateway.delivery.skip_caught_up_offsets").gauge().value());
        refreshThreeTimes(guard);
        assertTrue(guard.admitting());
        assertEquals(0, earliestCalls.get());
        assertEquals(0, timestampCalls.get());
        assertEquals(3, latestCalls.get());
        assertEquals(9.0, metrics.get("mall.gateway.delivery.offsets_skipped").counter().count());

        committed.set(6);
        hardBoundary = 3;
        guard.refresh();
        assertTrue(guard.admitting());
        assertEquals(4, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        assertEquals(1, earliestCalls.get());
        assertEquals(2, timestampCalls.get());
        assertEquals(List.of(Set.of(new TopicPartition(SQL, 0))), queriedEarliest);
        assertEquals(List.of(Set.of(new TopicPartition(SQL, 0)), Set.of(new TopicPartition(SQL, 0))), queriedTimestamps);
        assertEquals(11.0, metrics.get("mall.gateway.delivery.offsets_skipped").counter().count());

        committed.set(-1);
        guard.refresh();
        assertEquals(7, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        committed.set(11);
        guard.refresh();
        assertFalse(guard.admitting());
        assertEquals(-1, metrics.get("mall.gateway.adaptive.kafka.lag").gauge().value());
        guard.close();
    }
}
