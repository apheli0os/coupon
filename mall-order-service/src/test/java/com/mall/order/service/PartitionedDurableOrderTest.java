package com.mall.order.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ActivityMeta;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationBatch;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.KafkaDurableOrderService.Outcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PartitionedDurableOrderTest {

    private static final String SIGNING_SEED = "test-sign-01";
    private static final long ACTIVITY_ID = 94905L;

    private static SeckillOrderMessage signed(String orderId, long userId, int slot, long seq, int bucket) {
        var msg = new SeckillOrderMessage();
        msg.setActivityId(ACTIVITY_ID);
        msg.setOrderId(orderId);
        msg.setUserId(userId);
        msg.setRequestKey("req-" + orderId);
        msg.setProductCode("SKU-1");
        msg.setMerchantId(10L);
        msg.setProductName("Flash");
        msg.setSeckillPrice(new BigDecimal("19.90"));
        msg.setQuantity(1);
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        msg.setAdmissionEpoch(1L);
        msg.setAllocationSlot(slot);
        msg.setAllocationVersion(1);
        msg.setAllocationSeq(seq);
        msg.setStockBucket(bucket);
        msg.setAllocationSignature(KafkaDurableCredential.sign(
                SIGNING_SEED, ACTIVITY_ID, 1L, slot, 1, orderId, userId, msg.getRequestKey()));
        return msg;
    }

    @Test
    void enforcesPartitionOwnershipInBatchAndSingleConsumeAndAlignsEightPartitionsWithOrderShards() {
        var orderMapper = mock(SeckillOrderMapper.class);
        var recordMapper = mock(KafkaDurableRecordMapper.class);
        var releaseMapper = mock(ReleasedReservationMapper.class);
        var reservations = mock(KafkaDurableReservationStore.class);
        var tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenAnswer(inv -> inv.getArgument(0,
                org.springframework.transaction.support.TransactionCallback.class).doInTransaction(null));
        doAnswer(inv -> {
            inv.getArgument(0, Consumer.class).accept(null);
            return null;
        }).when(tx).executeWithoutResult(any());

        var registry = new SimpleMeterRegistry();
        try {
            var service = new KafkaDurableOrderService(
                    orderMapper, recordMapper, releaseMapper, reservations, tx,
                    new InternalServiceKey(SIGNING_SEED, new MockEnvironment()), registry);
            var env = new MockEnvironment()
                    .withProperty("mall.order.kafka-durable.combined-check", "true")
                    .withProperty("mall.order.kafka-durable.batch-redis", "true")
                    .withProperty("mall.seckill.kafka-durable.activity-partitions", "8")
                    .withProperty("mall.kafka.topic.partitions", "8");
            service.configureCombinedCheck(env);

            int lane = 3;
            long u1 = 3L;
            long u2 = 11L;
            int expectedPartition = KafkaDurablePartitioning.orderPartition(ACTIVITY_ID, u1, 8, 8);
            assertEquals(expectedPartition, KafkaDurablePartitioning.orderPartition(ACTIVITY_ID, u2, 8, 8));
            assertTrue(OrderShardRouting.sameTableShard(true, List.of(new Delivery(u1, "o1"), new Delivery(u2, "o2"))));

            var m1 = signed("o1", u1, lane + 1, 1L, 3);
            var m2 = signed("o2", u2, lane + 9, 2L, 11);
            var meta = new ActivityMeta("redis-kafka-durable", 1L, 100, "run-1");
            when(reservations.readBatch(eq(ACTIVITY_ID), eq(List.of("o1", "o2")))).thenReturn(new ReservationBatch(meta, List.of(
                    new ReservationSnapshot("o1", ReservationState.KAFKA_ACKED, u1, "req-o1", 3, 1L, lane + 1, 1, 1L, expectedPartition, 0L, m1),
                    new ReservationSnapshot("o2", ReservationState.KAFKA_ACKED, u2, "req-o2", 11, 1L, lane + 9, 1, 2L, expectedPartition, 1L, m2))));
            when(recordMapper.noReplayOrBlockedAllocation(anyList())).thenReturn(true);
            when(recordMapper.insertCreatedBatch(anyList())).thenReturn(2);
            when(orderMapper.insertBatchStrict(anyList())).thenReturn(2);
            when(reservations.completeBatch(eq(ACTIVITY_ID), anyList())).thenReturn(true);

            var validBatch = List.of(
                    new ConsumerRecord<>("seckill-kafka-durable-v1", expectedPartition, 0L, Long.toString(ACTIVITY_ID), m1),
                    new ConsumerRecord<>("seckill-kafka-durable-v1", expectedPartition, 1L, Long.toString(ACTIVITY_ID), m2));
            assertTrue(service.tryCreateBatch(validBatch));

            var wrongSlot = signed("o3", u1, lane + 2, 3L, 3);
            var badBatch = List.of(
                    new ConsumerRecord<>("seckill-kafka-durable-v1", expectedPartition, 2L, Long.toString(ACTIVITY_ID), m1),
                    new ConsumerRecord<>("seckill-kafka-durable-v1", expectedPartition, 3L, Long.toString(ACTIVITY_ID), wrongSlot));
            assertFalse(service.tryCreateBatch(badBatch));

            when(recordMapper.insertQuarantine(anyString(), anyLong(), anyLong(), anyString(), anyLong(),
                    anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyInt(), anyLong(), anyString())).thenReturn(1);
            Outcome quarantined = service.consume(wrongSlot, expectedPartition, 3L);
            assertEquals(Outcome.QUARANTINED, quarantined);
            verify(recordMapper).insertQuarantine(eq("o3"), eq(ACTIVITY_ID), eq(u1), eq("req-o3"), eq(1L),
                    eq(lane + 2), eq(1), eq(3L), eq(3), anyString(), eq(expectedPartition), eq(3L),
                    eq("PARTITION_OWNERSHIP_CONFLICT"));
        } finally {
            registry.close();
        }
    }
}
