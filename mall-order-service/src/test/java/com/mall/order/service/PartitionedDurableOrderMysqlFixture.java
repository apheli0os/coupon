package com.mall.order.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.common.seckill.KafkaDurableReservationStore.ReserveOutcome;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class PartitionedDurableOrderMysqlFixture {

    private PartitionedDurableOrderMysqlFixture() {
    }

    public static void verifyEightLaneBatchAndQuarantine(
            SeckillOrderMapper orderMapper,
            KafkaDurableRecordMapper recordMapper,
            ReleasedReservationMapper releaseMapper,
            KafkaDurableReservationStore store,
            TransactionTemplate transactions,
            InternalServiceKey internalKey,
            JdbcTemplate jdbc,
            StringRedisTemplate redis) {
        long activityId = 94608L;
        int stock = 40;
        int lanes = 8;
        var registry = new SimpleMeterRegistry();
        try {
            var service = new KafkaDurableOrderService(
                    orderMapper, recordMapper, releaseMapper, store, transactions, internalKey, registry);
            var env = new MockEnvironment()
                    .withProperty("mall.order.kafka-durable.combined-check", "true")
                    .withProperty("mall.order.kafka-durable.batch-redis", "true")
                    .withProperty("mall.seckill.kafka-durable.activity-partitions", Integer.toString(lanes))
                    .withProperty("mall.kafka.topic.partitions", "8");
            service.configureCombinedCheck(env);

            String runId = store.currentServerRunId();
            long epoch = store.publish(activityId, stock, 1L, Duration.ofMinutes(15), true, runId, lanes);
            assertEquals(1L, epoch);

            var byPartition = new LinkedHashMap<Integer, List<ConsumerRecord<String, SeckillOrderMessage>>>();
            var offsets = new LinkedHashMap<Integer, Long>();
            var orders = new ArrayList<String>(stock);
            for (int i = 0; i < stock; i++) {
                long userId = 950_000L + i;
                String orderId = "SK-IT-P8-" + i;
                String requestKey = "rk-it-" + i;
                var msg = buildMessage(orderId, activityId, userId, requestKey);
                var hold = store.reserve(msg, requestKey, Duration.ofMinutes(15), runId, 0L, lanes);
                assertEquals(ReserveOutcome.RESERVED, hold.outcome());
                msg.setAdmissionEpoch(hold.epoch());
                msg.setAllocationSlot(hold.slot());
                msg.setAllocationVersion(hold.version());
                msg.setAllocationSeq(hold.seq());
                msg.setStockBucket(hold.bucket());
                msg.setAllocationSignature(KafkaDurableCredential.sign(
                        internalKey.value(), activityId, hold.epoch(), hold.slot(), hold.version(), orderId, userId, requestKey));
                int partition = KafkaDurablePartitioning.orderPartition(activityId, userId, lanes, 8);
                assertTrue(KafkaDurablePartitioning.matchesOwnership(activityId, userId, hold.slot(), partition, lanes, 8));
                long offset = offsets.merge(partition, 1L, Long::sum) - 1L;
                assertEquals("ACKED", store.markAcked(
                        activityId, userId, requestKey, orderId, hold.epoch(), hold.slot(), hold.version(), partition, offset, msg));
                byPartition.computeIfAbsent(partition, ignored -> new ArrayList<>())
                        .add(new ConsumerRecord<>("seckill-it-p8", partition, offset, Long.toString(activityId), msg));
                orders.add(orderId);
            }

            assertEquals(8, byPartition.size());
            for (var batch : byPartition.values()) {
                assertEquals(5, batch.size());
                assertTrue(service.tryCreateBatch(batch));
            }

            assertEquals(stock, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM seckill_order WHERE activity_id = ?", Integer.class, activityId));
            assertEquals(stock, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM seckill_kafka_durable_record WHERE activity_id = ? AND state = 'CREATED'",
                    Integer.class, activityId));
            assertEquals(stock, jdbc.queryForObject(
                    "SELECT COUNT(DISTINCT allocation_slot) FROM seckill_kafka_durable_record WHERE activity_id = ?",
                    Integer.class, activityId));
            int remaining = 0;
            for (int b = 0; b < RedisKey.SECKILL_STOCK_BUCKETS; b++) {
                String raw = redis.opsForValue().get(RedisKey.seckillStockBucket(activityId, b));
                remaining += raw == null ? 0 : Integer.parseInt(raw);
            }
            assertEquals(0, remaining);
            for (String orderId : orders) {
                assertEquals(ReservationState.ORDER_CREATED, store.findReservation(activityId, orderId).state());
            }

            long badUser = 950_000L;
            int rightPart = KafkaDurablePartitioning.orderPartition(activityId, badUser, lanes, 8);
            int wrongPart = (rightPart + 1) % 8;
            var badMsg = buildMessage("SK-IT-P8-BAD", activityId, badUser, "rk-it-bad");
            badMsg.setAdmissionEpoch(1L);
            badMsg.setAllocationSlot(1);
            badMsg.setAllocationVersion(1);
            badMsg.setAllocationSeq(999L);
            badMsg.setStockBucket(0);
            badMsg.setAllocationSignature(KafkaDurableCredential.sign(
                    internalKey.value(), activityId, 1L, 1, 1, badMsg.getOrderId(), badUser, "rk-it-bad"));
            assertEquals(KafkaDurableOrderService.Outcome.QUARANTINED, service.consume(badMsg, wrongPart, 999L));
            assertEquals(1, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM seckill_kafka_durable_quarantine WHERE activity_id = ? AND quarantine_reason = 'PARTITION_OWNERSHIP_CONFLICT'",
                    Integer.class, activityId));
        } finally {
            registry.close();
            jdbc.update("DELETE FROM seckill_kafka_durable_quarantine WHERE activity_id = ?", activityId);
            jdbc.update("DELETE FROM seckill_kafka_durable_record WHERE activity_id = ?", activityId);
            jdbc.update("DELETE FROM seckill_order WHERE activity_id = ?", activityId);
            Set<String> keys = redis.keys("seckill:{" + activityId + "}*");
            if (keys != null && !keys.isEmpty()) {
                redis.delete(keys);
            }
            redis.opsForSet().remove(RedisKey.seckillKafkaDurableCatalog(), Long.toString(activityId));
        }
    }

    private static SeckillOrderMessage buildMessage(String orderId, long activityId, long userId, String requestKey) {
        var msg = new SeckillOrderMessage();
        msg.setOrderId(orderId);
        msg.setActivityId(activityId);
        msg.setUserId(userId);
        msg.setRequestKey(requestKey);
        msg.setProductCode("SKU-P8");
        msg.setMerchantId(10L);
        msg.setProductName("FlashItem");
        msg.setSeckillPrice(new BigDecimal("19.90"));
        msg.setQuantity(1);
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        return msg;
    }
}
