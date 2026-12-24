package com.mall.seckill.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.seckill.service.KafkaDurableFenceFollower.ArbitrationOutcome;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionedSeckillOwnershipTest {

    private static final String TOPIC = "seckill-kafka-durable-v1";
    private static final String SIGNING_SEED = "test-sign-01";
    private static final long ACTIVITY_ID = 94905L;
    private static final int LANES = 4;
    private static final int TOPIC_PARTITIONS = 8;

    private static SeckillOrderMessage signed(String orderId, long userId, String reqKey, int slot, long seq) {
        var msg = new SeckillOrderMessage();
        msg.setActivityId(ACTIVITY_ID);
        msg.setOrderId(orderId);
        msg.setUserId(userId);
        msg.setRequestKey(reqKey);
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        msg.setAdmissionEpoch(1L);
        msg.setAllocationSlot(slot);
        msg.setAllocationVersion(1);
        msg.setAllocationSeq(seq);
        msg.setAllocationSignature(KafkaDurableCredential.sign(
                SIGNING_SEED, ACTIVITY_ID, 1L, slot, 1, orderId, userId, reqKey));
        return msg;
    }

    @Test
    void perPartitionFenceLanesArbitrateSameActivityInParallelAndRejectOwnershipViolations() throws Exception {
        long lane0User = 100L;
        long lane1User = 101L;
        int p0 = KafkaDurablePartitioning.orderPartition(ACTIVITY_ID, lane0User, LANES, TOPIC_PARTITIONS);
        int p1 = KafkaDurablePartitioning.orderPartition(ACTIVITY_ID, lane1User, LANES, TOPIC_PARTITIONS);
        int lane0Slot = 1;
        int lane1Slot = 2;

        var lane0Blocked = new CountDownLatch(1);
        var releaseLane0 = new CountDownLatch(1);
        var consumers = new ConcurrentHashMap<Integer, MockConsumer<String, SeckillOrderMessage>>();

        MockConsumer<String, SeckillOrderMessage> c0 = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public synchronized ConsumerRecords<String, SeckillOrderMessage> poll(Duration timeout) {
                lane0Blocked.countDown();
                try {
                    assertTrue(releaseLane0.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.poll(timeout);
            }
        };
        var tp0 = new TopicPartition(TOPIC, p0);
        c0.updateBeginningOffsets(Map.of(tp0, 0L));
        c0.updateEndOffsets(Map.of(tp0, 1L));
        c0.schedulePollTask(() -> c0.addRecord(new ConsumerRecord<>(
                TOPIC, p0, 0L, Long.toString(ACTIVITY_ID),
                signed("ord-l0", lane0User, "req-l0", lane0Slot, 10L))));
        consumers.put(p0, c0);

        MockConsumer<String, SeckillOrderMessage> c1 = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        var tp1 = new TopicPartition(TOPIC, p1);
        c1.updateBeginningOffsets(Map.of(tp1, 0L));
        c1.updateEndOffsets(Map.of(tp1, 2L));
        c1.schedulePollTask(() -> {
            c1.addRecord(new ConsumerRecord<>(
                    TOPIC, p1, 0L, Long.toString(ACTIVITY_ID),
                    signed("ord-l1", lane1User, "req-l1", lane1Slot, 12L)));
            c1.addRecord(new ConsumerRecord<>(
                    TOPIC, p1, 1L, Long.toString(ACTIVITY_ID),
                    signed("ord-l1-dup-slot", 105L, "req-l1-dup", lane1Slot, 13L)));
        });
        consumers.put(p1, c1);

        for (int p : KafkaDurablePartitioning.activityPartitions(ACTIVITY_ID, LANES, TOPIC_PARTITIONS)) {
            consumers.computeIfAbsent(p, partition -> {
                var empty = new MockConsumer<String, SeckillOrderMessage>(OffsetResetStrategy.EARLIEST);
                var tp = new TopicPartition(TOPIC, partition);
                empty.updateBeginningOffsets(Map.of(tp, 0L));
                empty.updateEndOffsets(Map.of(tp, 0L));
                return empty;
            });
        }

        var follower = new KafkaDurableFenceFollower(
                TOPIC, Duration.ofSeconds(5), new MockConsumer<>(OffsetResetStrategy.EARLIEST), false,
                new InternalServiceKey(SIGNING_SEED, new MockEnvironment()), consumers::get);
        follower.configurePartitioning(LANES, TOPIC_PARTITIONS);

        var pool = Executors.newFixedThreadPool(2);
        try {
            var f0 = pool.submit(() -> follower.arbitrate(
                    ACTIVITY_ID, "ord-l0", lane0User, "req-l0", 1L, lane0Slot, 1, p0, 0L, e -> false));
            assertTrue(lane0Blocked.await(3, TimeUnit.SECONDS));

            var lane1Win = follower.arbitrate(
                    ACTIVITY_ID, "ord-l1", lane1User, "req-l1", 1L, lane1Slot, 1, p1, 0L, e -> false);
            assertEquals(ArbitrationOutcome.WINNER, lane1Win.outcome());
            assertEquals(p1, lane1Win.canonicalPartition());

            var lane1SlotConflict = follower.arbitrate(
                    ACTIVITY_ID, "ord-l1-dup-slot", 105L, "req-l1-dup", 1L, lane1Slot, 1, p1, 1L, e -> false);
            assertEquals(ArbitrationOutcome.CONFLICT_LOSER, lane1SlotConflict.outcome());
            assertEquals("SLOT_VERSION_CONFLICT", lane1SlotConflict.reason());

            var wrongPartition = follower.arbitrate(
                    ACTIVITY_ID, "ord-bad-p", lane1User, "req-bad", 1L, lane1Slot, 1, p0, 0L, e -> false);
            assertEquals(ArbitrationOutcome.CONFLICT_LOSER, wrongPartition.outcome());
            assertEquals("PARTITION_OWNERSHIP_CONFLICT", wrongPartition.reason());

            var wrongSlotLane = follower.arbitrate(
                    ACTIVITY_ID, "ord-bad-slot", lane1User, "req-bad-slot", 1L, lane0Slot, 1, p1, 0L, e -> false);
            assertEquals(ArbitrationOutcome.CONFLICT_LOSER, wrongSlotLane.outcome());
            assertEquals("PARTITION_OWNERSHIP_CONFLICT", wrongSlotLane.reason());

            releaseLane0.countDown();
            var lane0Win = f0.get(3, TimeUnit.SECONDS);
            assertEquals(ArbitrationOutcome.WINNER, lane0Win.outcome());
            assertEquals(p0, lane0Win.canonicalPartition());

            assertEquals(13L, follower.syncAndGetMaxSeq(ACTIVITY_ID));
        } finally {
            releaseLane0.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
