package com.mall.seckill.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationOutcome;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationResult;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class KafkaDurableFenceFollowerTest {

    private static final String TOPIC = "seckill-kafka-durable-v1";
    private static final String SECRET = "fence-test-secret-2026";

    private static SeckillOrderMessage signed(
            long activityId, String orderId, long userId, String reqKey, long epoch, int slot, int ver, long seq) {
        SeckillOrderMessage msg = new SeckillOrderMessage();
        msg.setActivityId(activityId);
        msg.setOrderId(orderId);
        msg.setUserId(userId);
        msg.setRequestKey(reqKey);
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        msg.setAdmissionEpoch(epoch);
        msg.setAllocationSlot(slot);
        msg.setAllocationVersion(ver);
        msg.setAllocationSeq(seq);
        msg.setAllocationSignature(KafkaDurableCredential.sign(SECRET, activityId, epoch, slot, ver, orderId, userId, reqKey));
        return msg;
    }

    private static PartitionInfo metadata(String topic, int partition) {
        var broker = new Node(1, "local", 9092);
        return new PartitionInfo(topic, partition, broker, new Node[]{broker}, new Node[]{broker});
    }

    @Test
    void everyReadVerifiesFullMetadataWithoutDiscardingAssignedOffsets() {
        var calls = new AtomicInteger();
        var assignments = new AtomicInteger();
        var first = new TopicPartition(TOPIC, 0);
        var second = new TopicPartition(TOPIC, 1);
        var consumer = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public void assign(Collection<TopicPartition> partitions) {
                assignments.incrementAndGet();
                super.assign(partitions);
            }

            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                calls.incrementAndGet();
                return Map.of(first, 0L, second, 0L);
            }
        };
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(1), consumer, false);
        follower.configurePartitioning(1, 2);
        var zero = metadata(TOPIC, 0);
        var one = metadata(TOPIC, 1);
        consumer.updatePartitions(TOPIC, List.of(zero));
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(1));
        consumer.updatePartitions(TOPIC, List.of(zero, one));
        assertEquals(0L, follower.syncAndGetMaxSeq(1));
        consumer.updatePartitions(TOPIC, List.of(one, zero));
        assertEquals(0L, follower.syncAndGetMaxSeq(1));
        for (var malformed : List.of(List.of(one), List.of(zero, zero), List.of(zero, metadata(TOPIC, 2)),
                List.of(zero, metadata("another", 1)), List.of(zero, one, metadata(TOPIC, 2)))) {
            consumer.updatePartitions(TOPIC, malformed);
            assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(1));
            assertEquals(ArbitrationOutcome.UNKNOWN,
                    follower.arbitrate(1, "o", 2, "r", 1, 1, 1, 0, 0, null).outcome());
        }
        assertEquals(1, assignments.get());
        assertEquals(2, calls.get());
        consumer.updatePartitions(TOPIC, List.of(zero, one));
        assertEquals(0L, follower.syncAndGetMaxSeq(1));
        assertEquals(3, calls.get());
        assertEquals(1, assignments.get());
    }

    @Test
    void metadataOffsetsAndPositionShareOneBudgetAndAnOverrunCannotPublish() {
        var time = new AtomicLong();
        var partition = new TopicPartition(TOPIC, 0);
        var probes = new AtomicInteger();
        var consumer = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public List<PartitionInfo> partitionsFor(String topic, Duration timeout) {
                assertEquals(100L, timeout.toNanos());
                time.addAndGet(17L);
                return List.of(metadata(topic, 0));
            }

            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                assertEquals(83L, timeout.toNanos());
                time.addAndGet(30L);
                return Map.of(partition, 1L);
            }

            @Override
            public long position(TopicPartition tp) {
                throw new AssertionError("Unexpected default timeout");
            }

            @Override
            public long position(TopicPartition tp, Duration timeout) {
                assertEquals(partition, tp);
                assertEquals(53L, timeout.toNanos());
                time.addAndGet(probes.incrementAndGet() == 1 ? 54L : 6L);
                return 1;
            }
        };
        var meters = new SimpleMeterRegistry();
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofNanos(100), consumer, false, null, null, time::get);
        follower.configureReadSharing(true, meters);
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(42));
        assertEquals(0.0, meters.get("mall.seckill.kafka_durable.fence_syncs").counter().count());
        assertEquals(0L, follower.syncAndGetMaxSeq(42));
        assertEquals(2, probes.get());
        assertEquals(1.0, meters.get("mall.seckill.kafka_durable.fence_syncs").counter().count());
    }

    @Test
    void laneBudgetCannotRestartAtEachReaderOrAuthorizeAnExpiredArbitration() {
        var time = new AtomicLong();
        var seen = new java.util.ArrayList<Long>();
        var primary = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofNanos(100), primary, false, null,
                partition -> new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
                    @Override
                    public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                        time.addAndGet(10);
                        return Map.of(partitions.iterator().next(), 1L);
                    }

                    @Override
                    public long position(TopicPartition tp, Duration timeout) {
                        seen.add(timeout.toNanos());
                        time.addAndGet(seen.size() == 1 ? 40 : 101);
                        return 1;
                    }
                }, time::get);
        follower.configurePartitioning(2, 2);
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(42));
        assertEquals(List.of(90L, 40L), seen);
        int p = com.mall.common.seckill.KafkaDurablePartitioning.orderPartition(42, 2, 2, 2);
        assertEquals(ArbitrationOutcome.UNKNOWN,
                follower.arbitrate(42, "o", 2, "r", 1, 1, 1, p, 0L, null).outcome());
        assertEquals(List.of(90L, 40L, 100L), seen);
    }

    @Test
    void eightLanesShareOnlyFreshCompleteSnapshotsAndStillConsumeThroughEachTarget() throws Exception {
        var registry = new SimpleMeterRegistry();
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var primary = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                assertEquals(8, partitions.size());
                int round = calls.incrementAndGet();
                if (round == 1) {
                    entered.countDown();
                    try {
                        assertTrue(resume.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException interrupted) {
                        throw new AssertionError(interrupted);
                    }
                }
                if (round == 3) {
                    return Map.of();
                }
                var ends = new java.util.HashMap<TopicPartition, Long>();
                for (var tp : partitions) {
                    ends.put(tp, round == 1 ? 0L : 1L);
                }
                return ends;
            }
        };
        var opened = new AtomicInteger();
        int base = com.mall.common.seckill.KafkaDurablePartitioning.basePartition(41, 8);
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(3), primary, true, null, partition -> {
            opened.incrementAndGet();
            var lane = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
            var tp = new TopicPartition(TOPIC, partition);
            lane.updateBeginningOffsets(Map.of(tp, 0L));
            int id = Math.floorMod(partition - base, 8);
            lane.schedulePollTask(() -> lane.addRecord(new ConsumerRecord<>(TOPIC, partition, 0L, "41",
                    signed(41L, "o" + id, 8L + id, "k" + id, 1L, id + 1, 1, 10L + id))));
            return lane;
        });
        follower.configurePartitioning(8, 8);
        follower.configureReadSharing(true, registry);
        var pool = Executors.newFixedThreadPool(3);
        try {
            var first = pool.submit(() -> follower.syncAndGetMaxSeq(41));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var second = pool.submit(() -> follower.syncAndGetMaxSeq(41));
            var third = pool.submit(() -> follower.syncAndGetMaxSeq(41));
            var requested = (AtomicLong) org.springframework.test.util.ReflectionTestUtils.getField(follower, "requested");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (requested.get() < 3 && System.nanoTime() < until) {
                Thread.sleep(5);
            }
            assertEquals(3L, requested.get());
            resume.countDown();
            first.get(5, TimeUnit.SECONDS);
            assertEquals(17L, second.get(5, TimeUnit.SECONDS));
            assertEquals(17L, third.get(5, TimeUnit.SECONDS));
            assertEquals(2, calls.get());
            assertEquals(8, opened.get());
            assertEquals(1, registry.get("mall.seckill.kafka_durable.fence_shared_reads").counter().count());
            assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(41));
            assertEquals(17L, follower.syncAndGetMaxSeq(41));
            assertEquals(4, calls.get());
        } finally {
            resume.countDown();
            pool.shutdownNow();
            follower.close();
            registry.close();
        }
        assertTrue(primary.closed());
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(41));
        assertThrows(IllegalStateException.class,
                () -> follower.inspectExisting(41, "o0", 8, "k0", 1, 1, 1, e -> false));
        assertEquals(8, opened.get());
    }

    @Test
    void waitingReadsShareAFreshSyncButRequestsArrivingDuringItNeedAnother() throws Exception {
        var p = new TopicPartition(TOPIC, 0);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                if (calls.incrementAndGet() == 1) {
                    started.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                    return Map.of(p, 0L);
                }
                return Map.of(p, 2L);
            }
        };
        var node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(p, 0L));
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "41", signed(41, "a", 1, "k", 1, 1, 1, 7)));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1, "42", signed(42, "b", 2, "k", 1, 2, 1, 9)));
        });
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(5), mock, false);
        var registry = new SimpleMeterRegistry();
        var metrics = new KafkaDurableMetrics(registry);
        follower.configureReadSharing(true, registry);
        follower.configureMetrics(metrics);
        var pool = Executors.newFixedThreadPool(3);
        try {
            var first = pool.submit(() -> follower.syncAndGetMaxSeq(41));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var second = pool.submit(() -> follower.syncAndGetMaxSeq(41));
            var third = pool.submit(() -> follower.syncAndGetMaxSeq(42));
            var requested = (AtomicLong) org.springframework.test.util.ReflectionTestUtils.getField(follower, "requested");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (requested.get() < 3 && System.nanoTime() < until) {
                Thread.sleep(5);
            }
            assertEquals(3, requested.get());
            release.countDown();
            assertEquals(0L, first.get(5, TimeUnit.SECONDS));
            assertEquals(7L, second.get(5, TimeUnit.SECONDS));
            assertEquals(9L, third.get(5, TimeUnit.SECONDS));
            assertEquals(2, calls.get());
            assertEquals(1, registry.get("mall.seckill.kafka_durable.fence_shared_reads").counter().count());
            assertEquals(9L, follower.syncAndGetMaxSeq(42));
            assertEquals(3, calls.get());
            assertEquals(3L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                    .tags("flow", "purchase", "stage", "fence_pre_sync", "outcome", "sync").timer().count());
            assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                    .tags("flow", "purchase", "stage", "fence_pre_sync", "outcome", "shared").timer().count());
            assertEquals(3L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                    .tags("flow", "purchase", "stage", "fence_pre_lock_wait", "outcome", "sync").timer().count());
            assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                    .tags("flow", "purchase", "stage", "fence_pre_lock_wait", "outcome", "shared").timer().count());
        } finally {
            release.countDown();
            pool.shutdownNow();
            registry.close();
        }
    }

    @Test
    void laterReadBetweenUnlockAndReturnCannotRewritePriorResult() {
        var p = new TopicPartition(TOPIC, 0);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        mock.updatePartitions(TOPIC, List.of(metadata(TOPIC, 0)));
        mock.updateBeginningOffsets(Map.of(p, 0L));
        mock.updateEndOffsets(Map.of(p, 0L));
        var registry = org.mockito.Mockito.mock(io.micrometer.core.instrument.MeterRegistry.class);
        var syncs = org.mockito.Mockito.mock(io.micrometer.core.instrument.Counter.class);
        org.mockito.Mockito.when(registry.counter("mall.seckill.kafka_durable.fence_syncs")).thenReturn(syncs);
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(5), mock, false);
        follower.configureReadSharing(true, registry);
        var calls = new AtomicInteger();
        org.mockito.Mockito.doAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                mock.updateEndOffsets(Map.of(p, 1L));
                mock.schedulePollTask(() -> mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "41",
                        signed(41, "a", 1, "k", 1, 1, 1, 7))));
                assertEquals(7L, follower.syncAndGetMaxSeq(41));
            }
            return null;
        }).when(syncs).increment();
        try {
            assertEquals(0L, follower.syncAndGetMaxSeq(41));
            assertEquals(2, calls.get());
            assertEquals(7L, follower.syncAndGetMaxSeq(41));
        } finally {
            follower.close();
            registry.close();
        }
    }

    @Test
    void callersQueuedBeforeTheNextMetadataReadKeepTheirPlace() throws Exception {
        var arrival = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var partition = new TopicPartition(TOPIC, 0);
        var reader = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                arrival.add(Thread.currentThread().getName());
                return Map.of(partition, 0L);
            }
        };
        reader.updatePartitions(TOPIC, List.of(metadata(TOPIC, 0)));
        reader.updateBeginningOffsets(Map.of(partition, 0L));
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(5), reader, false);
        var access = (java.util.concurrent.locks.ReentrantLock)
                org.springframework.test.util.ReflectionTestUtils.getField(follower, "access");
        assertNotNull(access);
        assertTrue(access.isFair());
        var first = Executors.newSingleThreadExecutor(task -> new Thread(task, "first"));
        var next = Executors.newSingleThreadExecutor(task -> new Thread(task, "next"));
        try {
            java.util.concurrent.Future<Long> a;
            java.util.concurrent.Future<Long> b;
            access.lock();
            try {
                a = first.submit(() -> follower.syncAndGetMaxSeq(41));
                waitForQueue(access, 1);
                b = next.submit(() -> follower.syncAndGetMaxSeq(42));
                waitForQueue(access, 2);
            } finally {
                access.unlock();
            }
            assertEquals(0L, a.get(5, TimeUnit.SECONDS));
            assertEquals(0L, b.get(5, TimeUnit.SECONDS));
            assertEquals(List.of("first", "next"), arrival);
        } finally {
            first.shutdownNow();
            next.shutdownNow();
            follower.close();
        }
    }

    private static void waitForQueue(java.util.concurrent.locks.ReentrantLock access, int count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (access.getQueueLength() < count && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertEquals(count, access.getQueueLength());
    }

    @Test
    void failedSharedReadReleasesAllWaitersAndNextCallRetriesFromKafka() throws Exception {
        var reader = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        var partition = new TopicPartition(TOPIC, 0);
        reader.updatePartitions(TOPIC, List.of(metadata(TOPIC, 0)));
        reader.updateBeginningOffsets(Map.of(partition, 0L));
        var registry = new SimpleMeterRegistry();
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(6), reader, false);
        follower.configureReadSharing(true, registry);
        var access = (java.util.concurrent.locks.ReentrantLock)
                org.springframework.test.util.ReflectionTestUtils.getField(follower, "access");
        var requests = (AtomicLong) org.springframework.test.util.ReflectionTestUtils.getField(follower, "requested");
        assertNotNull(access);
        assertNotNull(requests);
        var pool = Executors.newFixedThreadPool(3);
        var calls = new java.util.ArrayList<java.util.concurrent.Future<Long>>();
        try {
            access.lock();
            try {
                for (int i = 0; i < 3; i++) {
                    calls.add(pool.submit(() -> follower.syncAndGetMaxSeq(42)));
                }
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (requests.get() < 3 && System.nanoTime() < deadline) {
                    Thread.sleep(2);
                }
                assertEquals(3L, requests.get());
                waitForQueue(access, 1);
            } finally {
                access.unlock();
            }
            for (var future : calls) {
                var error = assertThrows(java.util.concurrent.ExecutionException.class, () -> future.get(3, TimeUnit.SECONDS));
                assertTrue(error.getCause() instanceof IllegalStateException);
            }
            assertEquals(0, registry.get("mall.seckill.kafka_durable.fence_shared_reads").counter().count());
            reader.updateEndOffsets(Map.of(partition, 0L));
            assertEquals(0L, follower.syncAndGetMaxSeq(42));
        } finally {
            pool.shutdownNow();
            follower.close();
            registry.close();
        }
    }

    @Test
    void incompleteEndOffsetsNeverAuthorizeASharedRead() {
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        var node = new Node(1, "b1", 9092);
        var p = new TopicPartition(TOPIC, 0);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(p, 0L));
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false);
        var registry = new SimpleMeterRegistry();
        var metrics = new KafkaDurableMetrics(registry);
        follower.configureReadSharing(true, registry);
        follower.configureMetrics(metrics);
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(41));
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_pre_sync", "outcome", "error").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_pre_lock_wait", "outcome", "error").timer().count());
        mock.updateEndOffsets(Map.of(p, 0L));
        assertEquals(0L, follower.syncAndGetMaxSeq(41));
        assertEquals(1, registry.get("mall.seckill.kafka_durable.fence_syncs").counter().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_pre_sync", "outcome", "sync").timer().count());
        registry.close();
    }

    @Test
    void observesCrossInstanceKafkaRecordsBeforeMysqlConsumption() {
        TopicPartition p0 = new TopicPartition(TOPIC, 0);
        MockConsumer<String, SeckillOrderMessage> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        Node n1 = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, n1, new Node[]{n1}, new Node[]{n1})));
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 1L));

        SeckillOrderMessage msg = new SeckillOrderMessage();
        msg.setActivityId(9001L);
        msg.setAllocationSeq(3L);
        mock.schedulePollTask(() -> mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "9001", msg)));

        KafkaDurableFenceFollower follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false);
        assertEquals(3L, follower.syncAndGetMaxSeq(9001L));
        assertEquals(0L, follower.syncAndGetMaxSeq(9002L));
    }

    @Test
    void arbitratesInFlightRollbackConflictBySinglePartitionOffsetOrder() {
        TopicPartition p0 = new TopicPartition(TOPIC, 0);
        MockConsumer<String, SeckillOrderMessage> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        Node n1 = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, n1, new Node[]{n1}, new Node[]{n1})));
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 2L));

        SeckillOrderMessage msgA = signed(9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 1L);
        SeckillOrderMessage msgB = signed(9001L, "ORD-B", 20L, "req-b", 1L, 1, 1, 1L);
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "9001", msgA));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "9001", msgB));
        });

        InternalServiceKey key = new InternalServiceKey(SECRET, new MockEnvironment());
        KafkaDurableFenceFollower follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false, key);

        ArbitrationResult winA = follower.arbitrate(9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 0, 0L, e -> false);
        assertEquals(ArbitrationOutcome.WINNER, winA.outcome());
        assertEquals(0, winA.canonicalPartition());
        assertEquals(0L, winA.canonicalOffset());

        ArbitrationResult loseB = follower.arbitrate(9001L, "ORD-B", 20L, "req-b", 1L, 1, 1, 0, 1L, e -> false);
        assertEquals(ArbitrationOutcome.CONFLICT_LOSER, loseB.outcome());
        assertEquals("ORD-A", loseB.winningOrderId());
        assertEquals("SLOT_VERSION_CONFLICT", loseB.reason());

        ArbitrationResult forged = follower.arbitrate(9001L, "ORD-FAKE", 30L, "req-f", 1L, 1, 1, 0, 1L, e -> false);
        assertEquals(ArbitrationOutcome.NOT_FOUND, forged.outcome());
    }

    @Test
    void allowsRebuyOnlyWhenEarlierSlotOwnerIsConfirmedReleasedAndIgnoresInvalidSignatures() {
        TopicPartition p0 = new TopicPartition(TOPIC, 0);
        MockConsumer<String, SeckillOrderMessage> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        Node n1 = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, n1, new Node[]{n1}, new Node[]{n1})));
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 3L));

        SeckillOrderMessage invalidSig = signed(9001L, "ORD-FORGED", 99L, "req-bad", 1L, 1, 1, 9L);
        invalidSig.setAllocationSignature("0".repeat(64));
        SeckillOrderMessage msgA = signed(9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 1L);
        SeckillOrderMessage msgB = signed(9001L, "ORD-B", 20L, "req-b", 1L, 1, 2, 2L);
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "9001", invalidSig));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "9001", msgA));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 2L, "9001", msgB));
        });

        InternalServiceKey key = new InternalServiceKey(SECRET, new MockEnvironment());
        KafkaDurableFenceFollower follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false, key);

        ArbitrationResult winA = follower.arbitrate(9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 0, 1L, e -> false);
        assertEquals(ArbitrationOutcome.WINNER, winA.outcome());

        ArbitrationResult blockedB = follower.arbitrate(9001L, "ORD-B", 20L, "req-b", 1L, 1, 2, 0, 2L, e -> false);
        assertEquals(ArbitrationOutcome.CONFLICT_LOSER, blockedB.outcome());
        assertEquals("ACTIVE_SLOT_CONFLICT", blockedB.reason());

        ArbitrationResult allowedB = follower.arbitrate(
                9001L, "ORD-B", 20L, "req-b", 1L, 1, 2, 0, 2L, e -> "ORD-A".equals(e.orderId()));
        assertEquals(ArbitrationOutcome.WINNER, allowedB.outcome());
        assertEquals(2L, allowedB.canonicalOffset());
    }

    @Test
    void arbitratesAgainstEarlierRecordsAcrossEmptyAndPartialFetches() {
        var partition = new TopicPartition(TOPIC, 0);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        Node node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        var first = signed(42L, "A", 1L, "a", 1L, 1, 1, 1L);
        var second = signed(42L, "B", 2L, "b", 1L, 1, 1, 2L);
        mock.schedulePollTask(() -> mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "42", first)));
        mock.schedulePollTask(() -> {});
        mock.schedulePollTask(() -> mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "42", second)));
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false,
                new InternalServiceKey(SECRET, new MockEnvironment()));

        var result = follower.arbitrate(42L, "B", 2L, "b", 1L, 1, 1, 0, 1L, null);
        assertEquals(ArbitrationOutcome.CONFLICT_LOSER, result.outcome());
        assertEquals("A", result.winningOrderId());
    }

    @Test
    void failsClosedWhenTopicHasNoPartitions() {
        MockConsumer<String, SeckillOrderMessage> mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.updatePartitions(TOPIC, List.of());

        KafkaDurableFenceFollower follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofMillis(200), mock, false);
        assertThrows(IllegalStateException.class, () -> follower.syncAndGetMaxSeq(9001L));
    }

    @Test
    void onlyComparesRelevantEarlierOwnersAndRetainsTheFirstOffsetOnReplay() {
        var partition = new TopicPartition(TOPIC, 0);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        Node node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 5L));
        var a = signed(42L, "A", 10L, "first", 1L, 1, 1, 1L);
        var b = signed(42L, "B", 10L, "second", 1L, 2, 1, 2L);
        var c = signed(42L, "C", 30L, "third", 1L, 3, 1, 3L);
        var d = signed(42L, "D", 10L, "first", 1L, 4, 1, 4L);
        mock.schedulePollTask(() -> {
            int offset = 0;
            for (var msg : List.of(a, b, c, a, d)) {
                mock.addRecord(new ConsumerRecord<>(TOPIC, 0, offset++, "42", msg));
            }
        });
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false,
                new InternalServiceKey(SECRET, new MockEnvironment()));
        assertEquals(4L, follower.syncAndGetMaxSeq(42L));
        assertEquals("ACTIVE_BUYER_CONFLICT",
                follower.arbitrate(42L, "B", 10L, "second", 1L, 2, 1, 0, 1L, e -> false).reason());
        assertEquals(ArbitrationOutcome.WINNER,
                follower.arbitrate(42L, "C", 30L, "third", 1L, 3, 1, 0, 2L, null).outcome());
        assertEquals(0L, follower.arbitrate(42L, "A", 10L, "first", 1L, 1, 1, 0, 3L, null).canonicalOffset());
        assertEquals("REQUEST_KEY_CONFLICT",
                follower.inspectExisting(42L, "D", 10L, "first", 1L, 4, 1, e -> true).reason());
    }

    @Test
    void blockedReleaseLookupDoesNotSerializeOtherBuyersOrAuthorizeAStaleReplay() throws Exception {
        var partition = new TopicPartition(TOPIC, 0);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        var node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(partition, 0L));
        mock.updateEndOffsets(Map.of(partition, 2L));
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "42", signed(42, "old", 10, "a", 1, 1, 1, 1)));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1, "42", signed(42, "other", 11, "b", 1, 2, 1, 2)));
        });
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false);
        var checking = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(2);
        try {
            var slow = workers.submit(() -> follower.inspectExisting(42, "new", 10, "c", 1, 1, 2, previous -> {
                checking.countDown();
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS));
                    return true;
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }));
            assertTrue(checking.await(2, TimeUnit.SECONDS));
            var independent = workers.submit(() -> follower.arbitrate(42, "other", 11, "b", 1, 2, 1, 0, 1, null));
            assertEquals(ArbitrationOutcome.WINNER, independent.get(2, TimeUnit.SECONDS).outcome());
            assertEquals("RELEASE_CHECK_IN_PROGRESS", follower.inspectExisting(42, "new", 10, "c", 1, 1, 2, e -> false).reason());
            mock.updateEndOffsets(Map.of(partition, 3L));
            mock.schedulePollTask(() -> mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 2, "42", signed(42, "new", 10, "c", 1, 1, 2, 3))));
            assertEquals(3L, follower.syncAndGetMaxSeq(42));
            resume.countDown();
            assertEquals("ACTIVITY_HISTORY_CHANGED", slow.get(2, TimeUnit.SECONDS).reason());
            assertEquals(ArbitrationOutcome.WINNER, follower.arbitrate(42, "new", 10, "c", 1, 1, 2, 0, 2, null).outcome());
        } finally {
            resume.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void signedRecordsOnTwoPartitionsDoNotFormAnActivityOrder() {
        var p0 = new TopicPartition(TOPIC, 0);
        var p1 = new TopicPartition(TOPIC, 1);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        Node node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node}),
                new PartitionInfo(TOPIC, 1, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(p0, 0L, p1, 0L));
        mock.updateEndOffsets(Map.of(p0, 1L, p1, 1L));
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "42", signed(42L, "A", 1L, "a", 1L, 1, 1, 1L)));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 1, 0L, "42", signed(42L, "B", 2L, "b", 1L, 1, 1, 1L)));
        });
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false,
                new InternalServiceKey(SECRET, new MockEnvironment()));
        assertEquals(1L, follower.syncAndGetMaxSeq(42L));
        assertEquals(ArbitrationOutcome.UNKNOWN,
                follower.arbitrate(42L, "A", 1L, "a", 1L, 1, 1, 0, 0L, e -> false).outcome());
        assertEquals(ArbitrationOutcome.UNKNOWN,
                follower.inspectExisting(42L, "B", 2L, "b", 1L, 1, 1, e -> false).outcome());
    }

    @Test
    void separatesPurchaseAndLookupArbitrationMetricsAndConflictOutcomes() {
        var p0 = new TopicPartition(TOPIC, 0);
        var mock = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
        Node node = new Node(1, "b1", 9092);
        mock.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node})));
        mock.updateBeginningOffsets(Map.of(p0, 0L));
        mock.updateEndOffsets(Map.of(p0, 2L));
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "9001", signed(9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 1L)));
            mock.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "9001", signed(9001L, "ORD-B", 20L, "req-b", 1L, 1, 1, 1L)));
        });
        var registry = new SimpleMeterRegistry();
        var metrics = new KafkaDurableMetrics(registry);
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(2), mock, false,
                new InternalServiceKey(SECRET, new MockEnvironment()));
        follower.configureMetrics(metrics);

        assertEquals(ArbitrationOutcome.WINNER,
                follower.arbitrate(AdmissionFlow.PURCHASE, 9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 0, 0L, e -> false).outcome());
        assertEquals(ArbitrationOutcome.CONFLICT_LOSER,
                follower.arbitrate(AdmissionFlow.PURCHASE, 9001L, "ORD-B", 20L, "req-b", 1L, 1, 1, 0, 1L, e -> false).outcome());
        assertEquals(ArbitrationOutcome.WINNER,
                follower.arbitrate(AdmissionFlow.LOOKUP, 9001L, "ORD-A", 10L, "req-a", 1L, 1, 1, 0, 0L, e -> false).outcome());
        assertEquals(ArbitrationOutcome.NOT_FOUND,
                follower.inspectExisting(AdmissionFlow.RECOVERY, 9001L, "ORD-NEW", 30L, "req-new", 1L, 3, 1, e -> false).outcome());

        assertEquals(2L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_arbitrate_sync", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_arbitrate_decide", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "purchase", "stage", "fence_arbitrate_decide", "outcome", "conflict").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "fence_arbitrate_sync", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "lookup", "stage", "fence_arbitrate_decide", "outcome", "ok").timer().count());
        assertEquals(1L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "recovery", "stage", "fence_arbitrate_decide", "outcome", "not_found").timer().count());
        assertEquals(0L, registry.get(KafkaDurableMetrics.ADMISSION_STAGE_METER)
                .tags("flow", "recovery", "stage", "fence_arbitrate_decide", "outcome", "error").timer().count());
        registry.close();
    }

    @Test
    void skipCaughtUpLaneSyncAvoidsRedundantPositionCallsAndAdvancesWhenNewRecordArrives() {
        var registry = new SimpleMeterRegistry();
        var round = new AtomicInteger();
        var base = com.mall.common.seckill.KafkaDurablePartitioning.basePartition(41L, 4);
        var p0 = Math.floorMod(base, 4);
        var p1 = Math.floorMod(base + 1, 4);
        var p2 = Math.floorMod(base + 2, 4);
        var p3 = Math.floorMod(base + 3, 4);
        var primary = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
            @Override
            public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                int current = round.incrementAndGet();
                return Map.of(
                        new TopicPartition(TOPIC, p0), 1L,
                        new TopicPartition(TOPIC, p1), current == 1 ? 1L : 2L,
                        new TopicPartition(TOPIC, p2), 0L,
                        new TopicPartition(TOPIC, p3), 0L);
            }
        };
        var positionCalls = new java.util.concurrent.ConcurrentHashMap<Integer, AtomicInteger>();
        var lanes = new java.util.concurrent.ConcurrentHashMap<Integer, MockConsumer<String, SeckillOrderMessage>>();
        var follower = new KafkaDurableFenceFollower(TOPIC, Duration.ofSeconds(3), primary, false, null, partition -> {
            var count = positionCalls.computeIfAbsent(partition, ignored -> new AtomicInteger());
            var consumer = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST) {
                @Override
                public long position(TopicPartition tp, Duration timeout) {
                    count.incrementAndGet();
                    return super.position(tp, timeout);
                }
            };
            var tp = new TopicPartition(TOPIC, partition);
            consumer.updateBeginningOffsets(Map.of(tp, 0L));
            if (partition == p0) {
                consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(TOPIC, p0, 0L, "41",
                        signed(41L, "o0", 4L, "k0", 1L, 1, 1, 10L))));
            } else if (partition == p1) {
                consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(TOPIC, p1, 0L, "41",
                        signed(41L, "o1", 5L, "k1", 1L, 2, 1, 11L))));
            }
            lanes.put(partition, consumer);
            return consumer;
        });
        follower.configurePartitioning(4, 4);
        follower.configureReadSharing(true, registry);
        follower.configureLaneSync(true, registry);
        assertEquals(1.0, registry.get("mall.seckill.kafka_durable.skip_caught_up_lane_sync").gauge().value());

        assertEquals(11L, follower.syncAndGetMaxSeq(41L));
        int p0CallsAfterRoundOne = positionCalls.get(p0).get();
        lanes.get(p1).schedulePollTask(() -> lanes.get(p1).addRecord(new ConsumerRecord<>(TOPIC, p1, 1L, "41",
                signed(41L, "o2", 9L, "k2", 1L, 6, 1, 20L))));

        assertEquals(20L, follower.syncAndGetMaxSeq(41L));
        assertEquals(p0CallsAfterRoundOne, positionCalls.get(p0).get());
        assertEquals(1.0, registry.get("mall.seckill.kafka_durable.fence_lane_syncs_skipped").counter().count());

        assertEquals(ArbitrationOutcome.WINNER,
                follower.arbitrate(41L, "o0", 4L, "k0", 1L, 1, 1, p0, 0L, e -> false).outcome());
        assertEquals(p0CallsAfterRoundOne, positionCalls.get(p0).get());
        assertEquals(2.0, registry.get("mall.seckill.kafka_durable.fence_lane_syncs_skipped").counter().count());
        registry.close();
    }
}
