package com.mall.seckill.service;

import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.config.SeckillAdmissionProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDurableProtectionGuardTest {

    private static final Node B1 = new Node(1, "b1", 9092);
    private static final Node B2 = new Node(2, "b2", 9092);
    private static final Node B3 = new Node(3, "b3", 9092);

    private static Config topicConfig(int minIsr, boolean unclean) {
        return new Config(List.of(
                new ConfigEntry("min.insync.replicas", Integer.toString(minIsr)),
                new ConfigEntry("unclean.leader.election.enable", Boolean.toString(unclean))));
    }

    @Test
    void healthyOnlyWhenRfAtLeast3IsrAtLeast2MinIsrAtLeast2AndUncleanFalse() {
        KafkaDurableProperties props = KafkaDurableProperties.defaults();
        var partitions = List.of(
                new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1, B2, B3)),
                new TopicPartitionInfo(1, B2, List.of(B1, B2, B3), List.of(B2, B3)));

        var ok = KafkaDurableProtectionGuard.evaluateMetadata(partitions, topicConfig(2, false), props, 2, 100L);
        assertTrue(ok.healthy());
        assertEquals(3, ok.minReplicas());
        assertEquals(2, ok.minIsr());
        assertEquals("OK", ok.reason());
    }

    @Test
    void rejectsSingleBrokerOrDegradedIsrOrUncleanElection() {
        KafkaDurableProperties props = KafkaDurableProperties.defaults();
        var singleReplica = List.of(new TopicPartitionInfo(0, B1, List.of(B1), List.of(B1)));
        assertFalse(KafkaDurableProtectionGuard.evaluateMetadata(singleReplica, topicConfig(2, false), props, 1, 100L).healthy());

        var degradedIsr = List.of(new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1)));
        var isrSnap = KafkaDurableProtectionGuard.evaluateMetadata(degradedIsr, topicConfig(2, false), props, 1, 100L);
        assertFalse(isrSnap.healthy());
        assertEquals("ISR_BELOW_MIN", isrSnap.reason());

        var healthyPartitions = List.of(new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1, B2, B3)));
        var badMinIsr = KafkaDurableProtectionGuard.evaluateMetadata(healthyPartitions, topicConfig(1, false), props, 1, 100L);
        assertFalse(badMinIsr.healthy());
        assertEquals("MIN_ISR_CONFIG_BELOW_MIN", badMinIsr.reason());

        var unclean = KafkaDurableProtectionGuard.evaluateMetadata(healthyPartitions, topicConfig(2, true), props, 1, 100L);
        assertFalse(unclean.healthy());
        assertEquals("UNCLEAN_LEADER_ELECTION_ENABLED", unclean.reason());
    }

    @Test
    void rejectsPartitionDriftMissingLeaderUnknownElectionAndInsufficientEffectiveIsr() {
        var props = KafkaDurableProperties.defaults();
        var partitions = List.of(new TopicPartitionInfo(0, B1, List.of(B1, B2, B3), List.of(B1, B2)));
        assertFalse(KafkaDurableProtectionGuard.evaluateMetadata(partitions, topicConfig(2, false), props, 2, 0).healthy());
        assertFalse(KafkaDurableProtectionGuard.evaluateMetadata(partitions, topicConfig(3, false), props, 1, 0).healthy());
        var minIsr = new ConfigEntry("min.insync.replicas", "2");
        for (Config config : List.of(new Config(List.of(minIsr)),
                new Config(List.of(minIsr, new ConfigEntry("unclean.leader.election.enable", "invalid"))))) {
            assertFalse(KafkaDurableProtectionGuard.evaluateMetadata(partitions, config, props, 1, 0).healthy());
        }
        var offline = List.of(new TopicPartitionInfo(0, null, List.of(B1, B2, B3), List.of(B1, B2)));
        assertFalse(KafkaDurableProtectionGuard.evaluateMetadata(offline, topicConfig(2, false), props, 1, 0).healthy());
    }

    @Test
    void publishesEffectiveActivityAndTopicWidthsAfterConfiguration() {
        var registry = new SimpleMeterRegistry();
        var mode = new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        var guard = new KafkaDurableProtectionGuard(mode, KafkaDurableProperties.defaults(),
                (topic, cfg, now) -> new KafkaDurableProtectionGuard.Snapshot(true, 3, 3, 2, true, now, "OK"),
                () -> 1L, registry);
        org.springframework.test.util.ReflectionTestUtils.setField(guard, "activityPartitions", 4);
        org.springframework.test.util.ReflectionTestUtils.setField(guard, "expectedPartitions", 12);
        org.junit.jupiter.api.Assertions.assertEquals(4.0,
                registry.get("mall.seckill.kafka_durable.activity_partitions").gauge().value());
        org.junit.jupiter.api.Assertions.assertEquals(12.0,
                registry.get("mall.seckill.kafka_durable.topic_partitions").gauge().value());
    }

    @Test
    void everyDurableTopicMustPassBeforeAdmissionResumes() {
        var mode = new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        var props = KafkaDurableProperties.defaults();
        for (String failed : List.of(props.topic(), props.topic() + ".DLQ",
                    props.cancelTopic(), props.cancelTopic() + ".DLQ")) {
            var guard = new KafkaDurableProtectionGuard(mode, props, (topic, cfg, now) ->
                    new KafkaDurableProtectionGuard.Snapshot(!topic.equals(failed), 3, 2, 2, true, now, "CHECK"),
                    () -> 1L, new SimpleMeterRegistry());
            assertFalse(guard.refresh().healthy());
            assertTrue(guard.currentSnapshot().reason().contains(failed));
            assertFalse(guard.isProtected());
        }
    }

    @Test
    void failsClosedWhenSnapshotStaleOrAdminThrows() {
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        KafkaDurableProperties props = new KafkaDurableProperties(
                "seckill-kafka-durable-v1", "seckill-kafka-durable-cancel-v1",
                3, 2, Duration.ofSeconds(3), Duration.ofSeconds(1), Duration.ofSeconds(5), true);
        SeckillAdmissionProperties mode = new SeckillAdmissionProperties(
                SeckillAdmissionProperties.Mode.REDIS_KAFKA_DURABLE);
        KafkaDurableProtectionGuard guard = new KafkaDurableProtectionGuard(
                mode,
                props,
                (topic, cfg, now) -> new KafkaDurableProtectionGuard.Snapshot(true, 3, 3, 2, true, now, "OK"),
                clock::get,
                new SimpleMeterRegistry());

        assertFalse(guard.isProtected());
        guard.refresh();
        assertTrue(guard.isProtected());

        clock.addAndGet(Duration.ofSeconds(6).toNanos());
        assertFalse(guard.isProtected());

        KafkaDurableProtectionGuard failingGuard = new KafkaDurableProtectionGuard(
                mode,
                props,
                (topic, cfg, now) -> {
                    throw new IllegalStateException("admin down");
                },
                clock::get,
                new SimpleMeterRegistry());
        failingGuard.refresh();
        assertFalse(failingGuard.isProtected());
    }

    @Test
    void rejectsBypassingProtectionLowerBoundsOrMismatchedTopics() {
        assertThrows(IllegalArgumentException.class, () -> new KafkaDurableProperties(
                "seckill-kafka-durable-v1", "seckill-kafka-durable-cancel-v1",
                3, 2, Duration.ofSeconds(3), Duration.ofSeconds(2), Duration.ofSeconds(10), false));
        assertThrows(IllegalArgumentException.class, () -> new KafkaDurableProperties(
                "seckill-kafka-durable-v1", "seckill-kafka-durable-cancel-v1",
                2, 2, Duration.ofSeconds(3), Duration.ofSeconds(2), Duration.ofSeconds(10), true));
        assertThrows(IllegalArgumentException.class, () -> new KafkaDurableProperties(
                "seckill-kafka-durable-v1", "seckill-kafka-durable-cancel-v1",
                3, 1, Duration.ofSeconds(3), Duration.ofSeconds(2), Duration.ofSeconds(10), true));
        assertThrows(IllegalArgumentException.class, () -> new KafkaDurableProperties(
                "custom-order-topic", "seckill-kafka-durable-cancel-v1",
                3, 2, Duration.ofSeconds(3), Duration.ofSeconds(2), Duration.ofSeconds(10), true));
        assertThrows(IllegalArgumentException.class, () -> new KafkaDurableProperties(
                "seckill-kafka-durable-v1", "custom-cancel-topic",
                3, 2, Duration.ofSeconds(3), Duration.ofSeconds(2), Duration.ofSeconds(10), true));
    }
}
