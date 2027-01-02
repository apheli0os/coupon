package com.mall.order.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ActivityMeta;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationBatch;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.order.consumer.KafkaDurableOrderConsumer;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.job.OrderEventRelay;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.KafkaDurableRecordMapper.DurableRecord;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.KafkaDurableOrderService.Outcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionSynchronization;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableOrderServiceTest {

    private static final String SECRET = "order-test-secret-key-2026";

    private SeckillOrderMapper orderMapper;
    private KafkaDurableRecordMapper recordMapper;
    private ReleasedReservationMapper releaseMapper;
    private KafkaDurableReservationStore reservations;
    private KafkaDurableOrderService service;
    private TransactionTemplate tx;
    private SimpleMeterRegistry registry;
    private Map<String, DurableRecord> recordsByOrder;
    private Map<String, DurableRecord> quarantineByCoord;
    private Map<String, SeckillOrder> ordersById;

    @BeforeEach
    void setUp() {
        orderMapper = mock(SeckillOrderMapper.class);
        recordMapper = mock(KafkaDurableRecordMapper.class);
        releaseMapper = mock(ReleasedReservationMapper.class);
        reservations = mock(KafkaDurableReservationStore.class);
        recordsByOrder = new HashMap<>();
        quarantineByCoord = new HashMap<>();
        ordersById = new HashMap<>();

        tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> cb = invocation.getArgument(0);
            var status = new org.springframework.transaction.support.SimpleTransactionStatus();
            var previous = new HashMap<>(recordsByOrder);
            var result = cb.doInTransaction(status);
            if (status.isRollbackOnly()) {
                recordsByOrder.clear();
                recordsByOrder.putAll(previous);
            }
            return result;
        });
        org.mockito.Mockito.doAnswer(invocation -> {
            java.util.function.Consumer<org.springframework.transaction.TransactionStatus> action = invocation.getArgument(0);
            action.accept(null);
            return null;
        }).when(tx).executeWithoutResult(any());

        when(recordMapper.findByOrderId(anyString())).thenAnswer(inv -> recordsByOrder.get(inv.getArgument(0)));
        when(recordMapper.lockByOrderId(anyString())).thenAnswer(inv -> recordsByOrder.get(inv.getArgument(0)));
        when(recordMapper.findByRequest(anyLong(), anyLong(), anyString())).thenAnswer(inv -> {
            long act = inv.getArgument(0);
            long uid = inv.getArgument(1);
            String rk = inv.getArgument(2);
            return recordsByOrder.values().stream()
                    .filter(r -> r.activityId() == act && r.userId() == uid && r.requestKey().equals(rk))
                    .findFirst().orElse(null);
        });
        when(recordMapper.insert(anyString(), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyString(), any(), any(), any())).thenAnswer(inv -> {
            DurableRecord rec = new DurableRecord(
                    inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3),
                    inv.getArgument(4), inv.getArgument(5), inv.getArgument(6), inv.getArgument(7),
                    inv.getArgument(8), inv.getArgument(9), inv.getArgument(10), inv.getArgument(11),
                    inv.getArgument(12), inv.getArgument(13));
            boolean slotVerClash = recordsByOrder.values().stream().anyMatch(existing ->
                    existing.activityId() == rec.activityId()
                            && existing.admissionEpoch() == rec.admissionEpoch()
                            && existing.allocationSlot() == rec.allocationSlot()
                            && existing.allocationVersion() == rec.allocationVersion());
            boolean activeSlotClash = "CREATED".equals(rec.state()) && recordsByOrder.values().stream().anyMatch(existing ->
                    existing.activityId() == rec.activityId()
                            && "CREATED".equals(existing.state())
                            && existing.allocationSlot() == rec.allocationSlot());
            if (recordsByOrder.containsKey(rec.orderId()) || slotVerClash || activeSlotClash) {
                throw new DuplicateKeyException("Unique constraint violation on seckill_kafka_durable_record");
            }
            recordsByOrder.put(rec.orderId(), rec);
            return 1;
        });
        when(recordMapper.findQuarantineByCoordinate(anyInt(), anyLong())).thenAnswer(inv ->
                quarantineByCoord.get(inv.getArgument(0) + ":" + inv.getArgument(1)));
        when(recordMapper.findQuarantineByRequest(anyLong(), anyLong(), anyString())).thenAnswer(inv -> {
            long act = inv.getArgument(0);
            long uid = inv.getArgument(1);
            String rk = inv.getArgument(2);
            return quarantineByCoord.values().stream()
                    .filter(r -> r.activityId() == act && r.userId() == uid && r.requestKey().equals(rk))
                    .findFirst().orElse(null);
        });
        when(recordMapper.insertQuarantine(anyString(), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyInt(), anyLong(), anyString())).thenAnswer(inv -> {
            DurableRecord q = new DurableRecord(
                    inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3),
                    inv.getArgument(4), inv.getArgument(5), inv.getArgument(6), inv.getArgument(7),
                    inv.getArgument(8), inv.getArgument(9), "QUARANTINED", inv.getArgument(10),
                    inv.getArgument(11), inv.getArgument(12));
            String coordKey = q.kafkaPartition() + ":" + q.kafkaOffset();
            if (quarantineByCoord.containsKey(coordKey)) {
                throw new DuplicateKeyException("Duplicate quarantine coordinate " + coordKey);
            }
            quarantineByCoord.put(coordKey, q);
            return 1;
        });
        when(recordMapper.markReleased(anyString(), anyLong())).thenAnswer(inv -> {
            String oid = inv.getArgument(0);
            DurableRecord cur = recordsByOrder.get(oid);
            if (cur == null || !"CREATED".equals(cur.state())) {
                return 0;
            }
            recordsByOrder.put(oid, new DurableRecord(
                    cur.orderId(), cur.activityId(), cur.userId(), cur.requestKey(),
                    cur.admissionEpoch(), cur.allocationSlot(), cur.allocationVersion(), cur.allocationSeq(),
                    cur.stockBucket(), cur.allocationSig(),
                    "RELEASED", cur.kafkaPartition(), cur.kafkaOffset(), cur.quarantineReason()));
            return 1;
        });
        when(orderMapper.findOwned(anyString(), anyLong())).thenAnswer(inv -> ordersById.get(inv.getArgument(0)));
        when(orderMapper.findByReceipt(anyLong(), anyLong(), anyString())).thenAnswer(inv -> ordersById.get(inv.getArgument(2)));
        when(orderMapper.insert(any(SeckillOrder.class))).thenAnswer(inv -> {
            SeckillOrder o = inv.getArgument(0);
            ordersById.put(o.getOrderId(), o);
            return 1;
        });

        registry = new SimpleMeterRegistry();
        service = new KafkaDurableOrderService(
                orderMapper, recordMapper, releaseMapper, reservations, tx,
                new InternalServiceKey(SECRET, new MockEnvironment()), registry);
    }

    @Test
    void exposesTheLoadedRoutingWidthsAndBatchLookupMode() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.seckill.kafka-durable.activity-partitions", "4")
                .withProperty("mall.kafka.topic.partitions", "12")
                .withProperty("mall.order.kafka-durable.batch-redis", "true"));
        assertEquals(4.0, registry.get("mall.order.kafka_durable.activity_partitions").gauge().value());
        assertEquals(12.0, registry.get("mall.order.kafka_durable.topic_partitions").gauge().value());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.batch_redis_enabled").gauge().value());
    }

    private static SeckillOrderMessage signed(String orderId, long userId, String reqKey, long epoch, int slot, int ver) {
        SeckillOrderMessage msg = new SeckillOrderMessage();
        msg.setActivityId(500L);
        msg.setUserId(userId);
        msg.setOrderId(orderId);
        msg.setRequestKey(reqKey);
        msg.setProductCode("SKU-1");
        msg.setMerchantId(1L);
        msg.setProductName("Item");
        msg.setSeckillPrice(new BigDecimal("10.00"));
        msg.setQuantity(1);
        msg.setStockBucket(3);
        msg.setCreateTime(LocalDateTime.now());
        msg.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
        msg.setAdmissionEpoch(epoch);
        msg.setAllocationSlot(slot);
        msg.setAllocationVersion(ver);
        msg.setAllocationSeq((long) ver);
        msg.setAllocationSignature(KafkaDurableCredential.sign(SECRET, 500L, epoch, slot, ver, orderId, userId, reqKey));
        return msg;
    }

    private List<ConsumerRecord<String, SeckillOrderMessage>> freshBatch() {
        service.configureCombinedCheck(new MockEnvironment());
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 5, "run-1"));
        var first = batchRecord(1);
        var second = batchRecord(2);
        when(recordMapper.isNewAllocation(anyInt(), anyLong(), anyString(), anyLong(), anyLong(), anyString()))
                .thenAnswer(invocation -> !recordsByOrder.containsKey(invocation.<String>getArgument(2)));
        when(recordMapper.noReplayOrBlockedAllocation(any())).thenAnswer(invocation -> {
            List<DurableRecord> rows = invocation.getArgument(0);
            return rows.stream().noneMatch(row -> recordsByOrder.containsKey(row.orderId()));
        });
        when(recordMapper.insertCreatedBatch(any())).thenAnswer(invocation -> {
            List<DurableRecord> rows = invocation.getArgument(0);
            if (rows.stream().anyMatch(row -> recordsByOrder.containsKey(row.orderId()))) {
                throw new DuplicateKeyException("Duplicate durable order");
            }
            rows.forEach(row -> recordsByOrder.put(row.orderId(), row));
            return rows.size();
        });
        return List.of(first, second);
    }

    private ConsumerRecord<String, SeckillOrderMessage> batchRecord(int slot) {
        var message = signed("batch-" + slot, slot, "req-" + slot, 1L, slot, 1);
        when(reservations.findReservation(500L, message.getOrderId())).thenReturn(new ReservationSnapshot(
                message.getOrderId(), ReservationState.KAFKA_ACKED, slot, message.getRequestKey(), 3, 1L,
                slot, 1, 1L, 0, slot, message.copy()));
        return new ConsumerRecord<>("orders", 0, slot, null, message);
    }

    @Test
    void largeSegmentsRejectDifferentRedisRunsAndOverlappingIdentitiesBeforeOpeningATransaction() {
        var rows = new java.util.ArrayList<>(freshBatch());
        for (int i = 3; i <= 64; i++) {
            rows.add(batchRecord(i));
        }
        var env = new MockEnvironment().withProperty("mall.order.kafka-durable.segment-limit", "64");
        assertThrows(IllegalArgumentException.class, () -> service.configureCombinedCheck(env));
        env.withProperty("mall.order.kafka-durable.batch-redis", "true");
        service.configureCombinedCheck(env);
        var snapshots = rows.stream().map(row -> reservations.findReservation(500, row.value().getOrderId())).toList();
        var first = new ReservationBatch(new ActivityMeta("redis-kafka-durable", 1, 64, "before"), snapshots.subList(0, 32));
        var second = new ReservationBatch(new ActivityMeta("redis-kafka-durable", 1, 64, "after"), snapshots.subList(32, 64));
        when(reservations.readBatch(eq(500L), any())).thenReturn(first, second);
        assertFalse(service.tryCreateBatch(rows));
        rows.set(63, new ConsumerRecord<>("orders", 0, 64, null, rows.get(0).value().copy()));
        assertFalse(service.tryCreateBatch(rows));
        verify(reservations, times(2)).readBatch(eq(500L), any());
        verify(tx, never()).execute(any());
        verify(reservations, never()).completeBatch(anyLong(), any());
        env.setActiveProfiles("sharding");
        assertThrows(IllegalArgumentException.class, () -> service.configureCombinedCheck(env));
    }

    @Test
    void onlyTheUnconfirmedRedisChunkFallsBackAfterOneLargeCommit() {
        var rows = new java.util.ArrayList<>(freshBatch());
        for (int i = 3; i <= 64; i++) {
            rows.add(batchRecord(i));
        }
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var snapshots = rows.stream().map(row -> reservations.findReservation(500, row.value().getOrderId())).toList();
        var meta = new ActivityMeta("redis-kafka-durable", 1, 64, "run");
        when(reservations.readBatch(eq(500L), any())).thenReturn(
                new ReservationBatch(meta, snapshots.subList(0, 32)), new ReservationBatch(meta, snapshots.subList(32, 64)));
        when(orderMapper.insertBatchStrict(any())).thenReturn(64);
        when(reservations.completeBatch(eq(500L), any())).thenReturn(true).thenThrow(new IllegalStateException("uncertain"));
        assertTrue(service.tryCreateBatch(rows));
        assertEquals(64, recordsByOrder.size());
        verify(tx).execute(any());
        verify(reservations, times(32)).complete(eq(500L), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        verify(reservations, never()).complete(500, 1, "req-1", "batch-1", 1, 1, 1);
        verify(reservations).complete(500, 33, "req-33", "batch-33", 1, 33, 1);
        assertEquals(1, registry.get("mall.order.kafka_durable.batch_completions").counter().count());
        assertEquals(1, registry.get("mall.order.kafka_durable.completion_fallbacks").counter().count());
    }

    @Test
    void extendedSegmentsRequireEveryReservationAndDoNotPublishOnAnUnconfirmedTransaction() {
        var rows = new java.util.ArrayList<>(freshBatch());
        for (int i = 3; i <= 33; i++) {
            rows.add(batchRecord(i));
        }
        assertFalse(service.tryCreateBatch(rows));
        var segment = rows.subList(0, 32);
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var snapshots = segment.stream().map(r -> reservations.findReservation(500, r.value().getOrderId())).toList();
        var meta = new ActivityMeta("redis-kafka-durable", 1L, 32, "run-1");
        var invalid = new java.util.ArrayList<>(snapshots);
        invalid.set(31, snapshots.get(0));
        when(reservations.readBatch(eq(500L), any())).thenReturn(new ReservationBatch(meta, invalid), new ReservationBatch(meta, snapshots));
        assertFalse(service.tryCreateBatch(segment));
        verify(tx, never()).execute(any());
        when(orderMapper.insertBatchStrict(any())).thenReturn(32);
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> cb = invocation.getArgument(0);
            cb.doInTransaction(null);
            throw new DataAccessResourceFailureException("Lost commit reply");
        }).when(tx).execute(any());
        assertThrows(DataAccessResourceFailureException.class, () -> service.tryCreateBatch(segment));
        assertEquals(32, recordsByOrder.size());
        assertEquals(0, registry.get("mall.order.kafka_durable.batched_orders").counter().count());
        verify(reservations, never()).completeBatch(anyLong(), any());
    }

    @Test
    void thirtyTwoIndependentClaimsAreCommittedTogetherAndReplaysAreNotReportedAsNew() {
        var rows = new java.util.ArrayList<>(freshBatch());
        for (int i = 3; i <= 32; i++) {
            rows.add(batchRecord(i));
        }
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 32, "run-1"));
        when(orderMapper.insertBatchStrict(any())).thenReturn(32);
        assertTrue(service.tryCreateBatch(rows));
        assertFalse(service.tryCreateBatch(rows));
        verify(recordMapper).insertCreatedBatch(any());
        verify(orderMapper).insertBatchStrict(any());
        assertEquals(32, recordsByOrder.size());
        assertEquals(32L, recordsByOrder.get("batch-32").kafkaOffset());
        assertEquals(32, registry.get("mall.order.kafka_durable.batched_orders").counter().count());
        assertEquals(1, registry.get("mall.order.kafka_durable.created_batches").counter().count());
    }

    @Test
    void singletonPipelineReadsBothKeysAndReconcilesReplayAfterLostOffsetCommit() {
        var record = freshBatch().get(0);
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var snapshot = reservations.findReservation(500, "batch-1");
        var meta = reservations.readMeta(500);
        when(reservations.readBatch(500, List.of("batch-1"))).thenReturn(new ReservationBatch(meta, List.of(snapshot)));
        clearInvocations(reservations);
        assertEquals(Outcome.CREATED, service.consume(record.value(), 0, 1L));
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(record.value(), 0, 1L));
        verify(reservations, never()).findReservation(anyLong(), anyString());
        verify(reservations, never()).readMeta(anyLong());
        assertEquals(2, registry.get("mall.order.kafka_durable.singleton_reads").counter().count());
        assertEquals(0, registry.get("mall.order.kafka_durable.singleton_fallbacks").counter().count());
        assertEquals(1, ordersById.size());
        verify(orderMapper).insert(any(SeckillOrder.class));
    }

    @Test
    void incompletePipelinesUseOriginalReadAndCannotIgnoreMissingReservationConflicts() {
        var record = freshBatch().get(0);
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        when(reservations.findReservation(500, "batch-1")).thenReturn(null);
        when(reservations.hasAllocationConflict(500, "batch-1")).thenReturn(true);
        var bad = new ReservationBatch(reservations.readMeta(500), List.of(reservations.findReservation(500, "batch-2")));
        when(reservations.readBatch(500, List.of("batch-1"))).thenReturn(bad).thenReturn(null)
                .thenThrow(new DataAccessResourceFailureException("unavailable pipeline"));
        clearInvocations(reservations);
        for (int i = 0; i < 3; i++) {
            assertEquals(Outcome.QUARANTINED, service.consume(record.value(), 0, 1L));
        }
        verify(reservations, times(3)).hasAllocationConflict(500, "batch-1");
        assertEquals(3, registry.get("mall.order.kafka_durable.singleton_fallbacks").counter().count());
        assertTrue(ordersById.isEmpty());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void pipelineCannotOverrideTheActivityEpochOrARelease() {
        var rows = freshBatch();
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var oldEpoch = new ActivityMeta("redis-kafka-durable", 2, 5, "run-2");
        var released = new ReservationSnapshot("batch-2", ReservationState.RELEASED, 2, "req-2", 3, 1,
                2, 1, 1, 0, 2, rows.get(1).value().copy());
        var stale = new ReservationBatch(oldEpoch, List.of(reservations.findReservation(500, "batch-1")));
        var closed = new ReservationBatch(reservations.readMeta(500), List.of(released));
        when(reservations.readBatch(500, List.of("batch-1"))).thenReturn(stale);
        when(reservations.readBatch(500, List.of("batch-2"))).thenReturn(closed);
        for (var record : rows) {
            assertEquals(Outcome.QUARANTINED, service.consume(record.value(), record.partition(), record.offset()));
        }
        assertEquals("EPOCH_MISMATCH", quarantineByCoord.get("0:1").quarantineReason());
        assertEquals("UNCONFIRMED_RELEASE", quarantineByCoord.get("0:2").quarantineReason());
        assertTrue(ordersById.isEmpty());
    }

    @Test
    void singleWriteMustActuallyPersistBeforeCompletingTheReservation() {
        var record = freshBatch().get(0);
        doReturn(0).when(orderMapper).insert(any(SeckillOrder.class));
        assertThrows(IllegalStateException.class, () -> service.consume(record.value(), 0, 1L));
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void missingSingleAllocationWriteCannotCreateAnUntrackedOrder() {
        var record = freshBatch().get(0);
        doReturn(0).when(recordMapper).insert(anyString(), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyString(), any(), any(), any());
        assertThrows(IllegalStateException.class, () -> service.consume(record.value(), 0, 1L));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void failedQuarantineInsertMustKeepTheKafkaRecordUnconfirmed() {
        var record = freshBatch().get(0);
        record.value().setAllocationSignature("invalid");
        doReturn(0).when(recordMapper).insertQuarantine(anyString(), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyInt(), anyLong(), anyString());
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service));
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(List.of(record)));
        assertEquals(0, failure.getIndex());
        assertTrue(failure.getCause() instanceof IllegalStateException);
        assertTrue(ordersById.isEmpty());
    }

    @Test
    void pipelineRequiresOrderedSnapshotsAndPreservesStockCeiling() {
        var batch = freshBatch();
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var rows = List.of(reservations.findReservation(500, "batch-1"), reservations.findReservation(500, "batch-2"));
        var meta = reservations.readMeta(500);
        when(reservations.readBatch(500, List.of("batch-1", "batch-2")))
                .thenReturn(null, new ReservationBatch(meta, List.of(rows.get(1), rows.get(0))),
                        new ReservationBatch(new ActivityMeta(meta.mode(), 1, 1, meta.runId()), rows),
                        new ReservationBatch(meta, rows));
        assertFalse(service.tryCreateBatch(batch));
        assertFalse(service.tryCreateBatch(batch));
        assertFalse(service.tryCreateBatch(batch));
        verify(tx, never()).execute(any());
        when(orderMapper.insertBatchStrict(any())).thenReturn(2);
        when(reservations.completeBatch(eq(500L), any())).thenReturn(true);
        assertTrue(service.tryCreateBatch(batch));
        verify(reservations).completeBatch(500, List.of(batch.get(0).value(), batch.get(1).value()));
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        assertEquals(1, registry.get("mall.order.kafka_durable.batch_completions").counter().count());
    }

    @Test
    void lostRedisReplyAfterCommitFallsBackToIdempotentCompletionOnly() {
        var batch = freshBatch();
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.batch-redis", "true"));
        var rows = List.of(reservations.findReservation(500, "batch-1"), reservations.findReservation(500, "batch-2"));
        var snapshot = new ReservationBatch(reservations.readMeta(500), rows);
        when(reservations.readBatch(500, List.of("batch-1", "batch-2"))).thenReturn(snapshot);
        when(orderMapper.insertBatchStrict(any())).thenReturn(2);
        when(reservations.completeBatch(eq(500L), any())).thenThrow(new DataAccessResourceFailureException("lost"));
        assertTrue(service.tryCreateBatch(batch));
        verify(recordMapper).insertCreatedBatch(any());
        verify(reservations).complete(500L, 1L, "req-1", "batch-1", 1L, 1, 1);
        verify(reservations).complete(500L, 2L, "req-2", "batch-2", 1L, 2, 1);
        assertEquals(1, registry.get("mall.order.kafka_durable.completion_fallbacks").counter().count());
    }

    @Test
    void recordsEachFirstCommitOnceEvenWhenAnEntireBatchIsReplayed() {
        var batch = freshBatch();
        when(orderMapper.insertBatchStrict(any())).thenAnswer(invocation -> {
            List<SeckillOrder> orders = invocation.getArgument(0);
            orders.forEach(order -> ordersById.put(order.getOrderId(), order));
            return orders.size();
        });
        var listener = new KafkaDurableOrderConsumer(service, null, registry);
        listener.onDurableBatch(batch);
        listener.onDurableBatch(batch);
        assertEquals(2, registry.get("mall.order.kafka_durable.listener.to.commit").timer().count());
        assertEquals(4, registry.get("mall.order.kafka_durable.record.clock.invalid").tag("reason", "missing").counter().count());
        assertEquals(2, registry.get("mall.order.kafka_durable.consume").tag("outcome", "created").counter().count());
    }

    @Test
    void uncertainCommitCannotProduceACompletedOrderSample() {
        var record = freshBatch().get(0);
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> callback = invocation.getArgument(0);
            assertEquals(Outcome.CREATED, callback.doInTransaction(null));
            throw new DataAccessResourceFailureException("commit acknowledgement lost");
        }).when(tx).execute(any());
        var listener = new KafkaDurableOrderConsumer(service, null, registry);
        assertThrows(DataAccessResourceFailureException.class, () -> listener.onDurableOrder(record));
        assertEquals(0, registry.get("mall.order.kafka_durable.listener.to.commit").timer().count());
        assertEquals(0, registry.get("mall.order.kafka_durable.consume").tag("outcome", "created").counter().count());
    }

    @Test
    void callerOwnedTransactionDelaysObservationUntilItsCommit() {
        var record = freshBatch().get(0);
        var listener = new KafkaDurableOrderConsumer(service, null, registry);
        var completed = registry.get("mall.order.kafka_durable.listener.to.commit").timer();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.initSynchronization();
        try {
            listener.onDurableOrder(record);
            assertEquals(0, completed.count());
            verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
            record.value().setRequestKey("mutated-after-persist");
            var callbacks = TransactionSynchronizationManager.getSynchronizations();
            assertEquals(1, callbacks.size());
            callbacks.get(0).afterCommit();
            assertEquals(1, completed.count());
            verify(reservations).complete(500, 1, "req-1", "batch-1", 1, 1, 1);
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void outerRollbackCannotPublishRedisOrWakeTheRelay() {
        var record = freshBatch().get(0);
        var relay = mock(OrderEventRelay.class);
        var provider = new StaticListableBeanFactory(Map.of("relay", relay)).getBeanProvider(OrderEventRelay.class);
        var listener = new KafkaDurableOrderConsumer(service, provider, registry);
        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.initSynchronization();
        try {
            listener.onDurableOrder(record);
            TransactionSynchronizationManager.getSynchronizations().forEach(callback ->
                    callback.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK));
            assertEquals(0, registry.get("mall.order.kafka_durable.listener.to.commit").timer().count());
            verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
            verify(relay, never()).wake();
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void cannotConfirmInsideAnOuterTransactionWithoutSynchronization() {
        var record = freshBatch().get(0);
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThrows(IllegalStateException.class, () -> service.consume(record.value(), record.partition(), record.offset()));
            verify(tx, never()).execute(any());
            verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void batchCreatesFreshOrdersThenDefersReplayToSingleRecordReconciliation() {
        var batch = freshBatch();
        when(orderMapper.insertBatchStrict(any())).thenAnswer(invocation -> {
            List<SeckillOrder> orders = invocation.getArgument(0);
            orders.forEach(order -> ordersById.put(order.getOrderId(), order));
            return orders.size();
        });
        assertTrue(service.tryCreateBatch(batch));
        verify(recordMapper).noReplayOrBlockedAllocation(any());
        verify(recordMapper).insertCreatedBatch(any());
        assertEquals(2L, recordsByOrder.get("batch-2").kafkaOffset());
        assertEquals(2, recordsByOrder.get("batch-2").allocationSlot());
        assertEquals("req-2", recordsByOrder.get("batch-2").requestKey());
        assertEquals(2, recordsByOrder.size());
        assertEquals(2, ordersById.size());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.created_batches").counter().count());
        assertEquals(2.0, registry.get("mall.order.kafka_durable.batched_orders").counter().count());
        assertEquals(2.0, registry.get("mall.order.kafka_durable.consume").tag("outcome", "created").counter().count());
        verify(reservations).complete(500L, 2L, "req-2", "batch-2", 1L, 2, 1);
        assertFalse(service.tryCreateBatch(batch));
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(batch.get(0).value(), 0, 1L));
        for (String phase : List.of("prepare", "begin", "check", "allocation", "orders", "finish", "redis")) {
            assertEquals(1, registry.get("mall.order.kafka_durable.batch.phase").tag("phase", phase).timer().count());
        }
    }

    @Test
    void nullableMerchantIsAllowedOnlyWhenBothCopiesAgree() {
        var batch = freshBatch();
        var first = batch.get(0).value();
        first.setMerchantId(null);
        assertFalse(service.tryCreateBatch(batch));
        verify(tx, never()).execute(any());
        when(reservations.findReservation(500L, first.getOrderId())).thenReturn(new ReservationSnapshot(
                first.getOrderId(), ReservationState.KAFKA_ACKED, 1L, first.getRequestKey(), 3, 1L,
                1, 1, 1L, 0, 1L, first.copy()));
        when(orderMapper.insertBatchStrict(any())).thenAnswer(invocation -> {
            List<SeckillOrder> rows = invocation.getArgument(0);
            assertNull(rows.get(0).getMerchantId());
            assertEquals(1L, rows.get(1).getMerchantId());
            return rows.size();
        });
        assertTrue(service.tryCreateBatch(batch));
    }

    @Test
    void mixedBatchChecksEveryCandidateBeforeWriting() {
        var batch = freshBatch();
        assertEquals(Outcome.CREATED, service.consume(batch.get(1).value(), 0, 2L));
        assertFalse(service.tryCreateBatch(batch));
        assertEquals(1, recordsByOrder.size());
        verify(orderMapper, never()).insertBatchStrict(any());
    }

    @Test
    void ineligibleBatchLeavesDatabaseUntouched() {
        var batch = freshBatch();
        var second = batch.get(1).value();
        assertFalse(service.tryCreateBatch(List.of(batch.get(0))));
        assertFalse(service.tryCreateBatch(List.of(batch.get(0), new ConsumerRecord<>("other", 0, 2, null, second))));
        assertFalse(service.tryCreateBatch(List.of(batch.get(0), new ConsumerRecord<>("orders", 1, 2, null, second))));
        assertFalse(service.tryCreateBatch(List.of(batch.get(1), batch.get(0))));
        assertFalse(service.tryCreateBatch(List.of(batch.get(0), new ConsumerRecord<>("orders", 0, 2, null, batch.get(0).value()))));
        service.configureCombinedCheck(new MockEnvironment().withProperty("mall.order.kafka-durable.combined-check", "false"));
        assertFalse(service.tryCreateBatch(batch));
        service.configureCombinedCheck(new MockEnvironment());
        second.setQuantity(7);
        assertFalse(service.tryCreateBatch(batch));
        second.setQuantity(1);
        second.setAllocationSignature("0".repeat(64));
        assertFalse(service.tryCreateBatch(batch));
        verify(tx, never()).execute(any());
    }

    @Test
    void partialAllocationCountCannotCommitOrdersOrCompleteRedis() {
        var batch = freshBatch();
        org.mockito.Mockito.doReturn(1).when(recordMapper).insertCreatedBatch(any());
        assertThrows(IllegalStateException.class, () -> service.tryCreateBatch(batch));
        verify(orderMapper, never()).insertBatchStrict(any());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void shortBatchWriteFailsWithoutRedisCompletionOrMetrics() {
        var batch = freshBatch();
        when(orderMapper.insertBatchStrict(any())).thenReturn(1);
        assertThrows(IllegalStateException.class, () -> service.tryCreateBatch(batch));
        assertTrue(registry.get("mall.order.kafka_durable.batch.phase").timers().stream().allMatch(timer -> timer.count() == 0));
        assertEquals(0.0, registry.get("mall.order.kafka_durable.consume").tag("outcome", "created").counter().count());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void ambientTransactionAndCommitFailureCannotCompleteRedis() {
        var batch = freshBatch();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertFalse(service.tryCreateBatch(batch));
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        verify(tx, never()).execute(any());
        when(orderMapper.insertBatchStrict(any())).thenReturn(2);
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> callback = invocation.getArgument(0);
            assertEquals(true, callback.doInTransaction(null));
            throw new DataAccessResourceFailureException("commit failed");
        }).when(tx).execute(any());
        assertThrows(DataAccessResourceFailureException.class, () -> service.tryCreateBatch(batch));
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        assertEquals(0.0, registry.get("mall.order.kafka_durable.created_batches").counter().count());
    }

    @Test
    void retriesOnlyOneKnownMysqlDeadlockInANewTransaction() {
        var batch = freshBatch();
        var deadlock = new org.springframework.dao.PessimisticLockingFailureException("retry",
                new java.sql.SQLException("deadlock", "40001", 1213));
        when(orderMapper.insertBatchStrict(any())).thenThrow(deadlock).thenReturn(2);
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> callback = invocation.getArgument(0);
            try {
                return callback.doInTransaction(null);
            } catch (org.springframework.dao.PessimisticLockingFailureException victim) {
                recordsByOrder.clear();
                throw victim;
            }
        }).when(tx).execute(any());
        assertTrue(service.tryCreateBatch(batch));
        assertEquals(2, recordsByOrder.size());
        verify(tx, times(2)).execute(any());
        verify(recordMapper, times(2)).noReplayOrBlockedAllocation(any());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.batch_deadlock_retries").counter().count());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.created_batches").counter().count());
    }

    @Test
    void repeatedDeadlocksCannotAdvanceTheBatchOrConfirmRedis() {
        var batch = freshBatch();
        org.mockito.Mockito.doThrow(new org.springframework.dao.PessimisticLockingFailureException("retry",
                new java.sql.SQLException("deadlock", "40001", 1213))).when(tx).execute(any());
        assertThrows(org.springframework.dao.PessimisticLockingFailureException.class, () -> service.tryCreateBatch(batch));
        verify(tx, times(2)).execute(any());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        assertTrue(recordsByOrder.isEmpty());
    }

    @Test
    void duplicateEscapesTransactionCallbackBeforeFallback() {
        var batch = freshBatch();
        when(orderMapper.insertBatchStrict(any())).thenThrow(new DuplicateKeyException("raced"));
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> callback = invocation.getArgument(0);
            DuplicateKeyException duplicate = assertThrows(DuplicateKeyException.class, () -> callback.doInTransaction(null));
            recordsByOrder.clear();
            throw duplicate;
        }).when(tx).execute(any());
        assertFalse(service.tryCreateBatch(batch));
        assertTrue(recordsByOrder.isEmpty());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void combinedReceiptReadUsesOneStatementForBothMissingAndReleasedOrders() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.combined-receipt-read", "true"));
        assertEquals(1.0, registry.get("mall.order.kafka_durable.combined_receipt_read").gauge().value());
        var released = new KafkaDurableReceiptView("original", "RELEASED", 8L, 3, 2, 0, 19L, null);
        when(recordMapper.findReceiptByRequest(500L, 101L, "first")).thenReturn(released);

        assertEquals(released, service.lookupByRequest(500L, 101L, "first"));
        assertNull(service.lookupByRequest(500L, 101L, "unknown"));
        verify(recordMapper).findReceiptByRequest(500L, 101L, "first");
        verify(recordMapper).findReceiptByRequest(500L, 101L, "unknown");
        verify(recordMapper, never()).findByRequest(anyLong(), anyLong(), anyString());
        verify(recordMapper, never()).findQuarantineByRequest(anyLong(), anyLong(), anyString());
    }

    @Test
    void combinedReceiptFailurePropagatesWithoutAnotherDatabaseRead() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.combined-receipt-read", "true"));
        when(recordMapper.findReceiptByRequest(500L, 101L, "request"))
                .thenThrow(new DataAccessResourceFailureException("unavailable"));

        assertThrows(DataAccessResourceFailureException.class, () -> service.lookupByRequest(500L, 101L, "request"));
        verify(recordMapper, never()).findByRequest(anyLong(), anyLong(), anyString());
        verify(recordMapper, never()).findQuarantineByRequest(anyLong(), anyLong(), anyString());
    }

    @Test
    void defaultAndShardedReceiptLookupsRetainSequentialReads() {
        service.configureCombinedCheck(new MockEnvironment());
        assertNull(service.lookupByRequest(500L, 101L, "default"));
        var sharded = new MockEnvironment().withProperty("mall.order.kafka-durable.combined-receipt-read", "true");
        sharded.setActiveProfiles("dev", "sharding");
        service.configureCombinedCheck(sharded);
        assertEquals(0.0, registry.get("mall.order.kafka_durable.combined_receipt_read").gauge().value());
        assertNull(service.lookupByRequest(500L, 101L, "sharded"));

        for (String key : List.of("default", "sharded")) {
            verify(recordMapper).findByRequest(500L, 101L, key);
            verify(recordMapper).findQuarantineByRequest(500L, 101L, key);
        }
        verify(recordMapper, never()).findReceiptByRequest(anyLong(), anyLong(), anyString());
    }

    @Test
    void newSingleDatabaseOrderUsesOneProbeAndReplayStillVerifiesOwnership() {
        service.configureCombinedCheck(new MockEnvironment());
        var message = signed("ORD-FAST", 101L, "request", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-FAST")).thenReturn(new ReservationSnapshot(
                "ORD-FAST", ReservationState.KAFKA_ACKED, 101L, "request", 3, 1L, 1, 1, 1L, 0, 1L, message));
        when(recordMapper.isNewAllocation(0, 1L, "ORD-FAST", 500L, 101L, "request")).thenReturn(true, false);
        assertEquals(Outcome.CREATED, service.consume(message, 0, 1L));
        verify(recordMapper, never()).findQuarantineByCoordinate(anyInt(), anyLong());
        verify(recordMapper, never()).findByOrderId(anyString());
        verify(recordMapper, never()).findByRequest(anyLong(), anyLong(), anyString());
        verify(recordMapper, never()).findAllocationQuarantineReason(anyString(), anyString());
        verify(releaseMapper, never()).find(anyLong(), anyLong(), anyString());
        verify(orderMapper, never()).findOwned(anyString(), anyLong());
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(message, 0, 1L));
        verify(orderMapper).findOwned("ORD-FAST", 101L);
        verify(orderMapper).insert(any(SeckillOrder.class));
    }

    @Test
    void originalKafkaRecordRepairsOnlyAMissingOrderOnAnotherShard() {
        var message = signed("SHARD-4", 4L, "rk", 1L, 1, 1);
        var environment = new MockEnvironment();
        environment.setActiveProfiles("sharding");
        service.configureCombinedCheck(environment);
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(message, 1, 7L));
        ordersById.clear();
        assertEquals("PENDING", service.lookupByRequest(500, 4, "rk").state());
        assertThrows(IllegalStateException.class, () -> service.consume(message, 1, 8L));
        assertThrows(IllegalStateException.class, () -> service.consume(message, 2, 7L));
        assertTrue(ordersById.isEmpty());
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(message, 1, 7L));
        assertEquals("CREATED", service.lookupByRequest(500, 4, "rk").state());
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(message, 1, 7L));
        assertEquals(1, recordsByOrder.size());
        assertEquals(1, ordersById.size());
    }

    @Test
    void missingOrderCannotResurrectReleasedAllocationOrReplaceDifferentPayload() {
        var env = new MockEnvironment();
        env.setActiveProfiles("sharding");
        service.configureCombinedCheck(env);
        var original = signed("SHARD-4", 4L, "rk", 1L, 1, 1);
        when(reservations.findReservation(500, "SHARD-4")).thenReturn(new ReservationSnapshot(
                "SHARD-4", ReservationState.KAFKA_ACKED, 4, "rk", 3, 1, 1, 1, 1, 1, 7, original.copy()));
        assertEquals(Outcome.CREATED, service.consume(original, 1, 7L));
        ordersById.clear();
        var changed = original.copy();
        changed.setSeckillPrice(new BigDecimal("0.01"));
        assertThrows(IllegalStateException.class, () -> service.consume(changed, 1, 7L));
        service.markReleasedOnCancel("SHARD-4", 4);
        assertEquals(Outcome.IGNORED_RELEASED, service.consume(original, 1, 7L));
        assertEquals("RELEASED", service.lookupByRequest(500, 4, "rk").state());
        assertTrue(ordersById.isEmpty());
    }

    @Test
    void combinedCheckNeverSpansShardsOrAnUnconfirmedReservation() {
        var message = signed("ORD-SHARD", 101L, "rk", 1L, 1, 1);
        var sharding = new MockEnvironment();
        sharding.setActiveProfiles("dev", "sharding");
        service.configureCombinedCheck(sharding);
        when(reservations.findReservation(500L, "ORD-SHARD")).thenReturn(new ReservationSnapshot(
                "ORD-SHARD", ReservationState.KAFKA_ACKED, 101L, "rk", 3, 1L, 1, 1, 1L, 1, 2L, message));
        assertEquals(Outcome.CREATED, service.consume(message, 1, 2L));
        service.configureCombinedCheck(new MockEnvironment());
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(signed("MISS", 103L, "r2", 1L, 2, 1), 1, 3L));
        verify(recordMapper, never()).isNewAllocation(anyInt(), anyLong(), anyString(), anyLong(), anyLong(), anyString());
    }

    @Test
    void failedCombinedCheckCannotFallThroughToAnInsert() {
        service.configureCombinedCheck(new MockEnvironment());
        var message = signed("ORD-FAIL", 101L, "rk", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-FAIL")).thenReturn(new ReservationSnapshot(
                "ORD-FAIL", ReservationState.KAFKA_ACKED, 101L, "rk", 3, 1L, 1, 1, 1L, 1, 2L, message));
        when(recordMapper.isNewAllocation(1, 2L, "ORD-FAIL", 500L, 101L, "rk"))
                .thenThrow(new DataAccessResourceFailureException("offline"));
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(message, 1, 2L));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
    }

    @Test
    void lastStockCancelThenRebuyThenReplayOldMessageNeverResurrects() {
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 1, "run-1"));

        SeckillOrderMessage msgA = signed("ORD-A", 101L, "req-a", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-A")).thenReturn(new ReservationSnapshot(
                "ORD-A", ReservationState.KAFKA_ACKED, 101L, "req-a", 3, 1L, 1, 1, 1L, 0, 10L, msgA));
        assertEquals(Outcome.CREATED, service.consume(msgA, 0, 10L));
        assertEquals(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET, ordersById.get("ORD-A").getStockBucket());
        assertEquals(3, recordsByOrder.get("ORD-A").stockBucket());
        verify(reservations).complete(500L, 101L, "req-a", "ORD-A", 1L, 1, 1);

        service.markReleasedOnCancel("ORD-A", 101L);
        KafkaDurableReceiptView releasedView = service.lookupByRequest(500L, 101L, "req-a");
        assertNotNull(releasedView);
        assertEquals("RELEASED", releasedView.state());
        assertEquals("ORD-A", releasedView.orderId());
        assertEquals(0, releasedView.partition());
        assertEquals(10L, releasedView.offset());

        SeckillOrderMessage msgB = signed("ORD-B", 202L, "req-b", 1L, 1, 2);
        when(reservations.findReservation(500L, "ORD-B")).thenReturn(new ReservationSnapshot(
                "ORD-B", ReservationState.KAFKA_ACKED, 202L, "req-b", 3, 1L, 1, 2, 2L, 0, 11L, msgB));
        assertEquals(Outcome.CREATED, service.consume(msgB, 0, 11L));

        assertEquals(Outcome.IGNORED_RELEASED, service.consume(msgA, 0, 10L));
        assertEquals("CREATED", recordsByOrder.get("ORD-B").state());
        assertEquals("RELEASED", recordsByOrder.get("ORD-A").state());
    }

    @Test
    void rejectsMissingOrNegativeKafkaCoordinates() {
        SeckillOrderMessage msg = signed("ORD-NEG", 101L, "req-neg", 1L, 1, 1);
        assertThrows(IllegalArgumentException.class, () -> service.consume(msg, -1, 0L));
        assertThrows(IllegalArgumentException.class, () -> service.consume(msg, 0, -1L));
        assertThrows(IllegalArgumentException.class, () -> service.consume(msg, null, 0L));
    }

    @Test
    void missingRedisReservationPausesActivityAndRecoversSignedOrderWithoutSilentDrop() {
        when(reservations.readMeta(500L)).thenReturn(null);
        when(reservations.findReservation(500L, "ORD-MISSING")).thenReturn(null);

        SeckillOrderMessage msg = signed("ORD-MISSING", 301L, "req-m", 1L, 1, 1);
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(msg, 0, 25L));
        verify(reservations).pause(500L);
        assertEquals("CREATED", recordsByOrder.get("ORD-MISSING").state());
    }

    @Test
    void invalidSignatureQuarantinesAndPausesWithoutCreatingOrder() {
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 5, "run-1"));
        SeckillOrderMessage forged = signed("ORD-BAD", 401L, "req-bad", 1L, 1, 1);
        forged.setAllocationSignature("f".repeat(64));

        assertEquals(Outcome.QUARANTINED, service.consume(forged, 0, 30L));
        verify(reservations).pause(500L);
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        assertEquals("QUARANTINED", quarantineByCoord.get("0:30").state());
        assertEquals("ORD-BAD", quarantineByCoord.get("0:30").orderId());
    }

    @Test
    void conflictingSlotVersionAndRequestKeyPersistInQuarantineLogWithoutLossOnUniqueKeyConflict() {
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 3, "run-1"));

        SeckillOrderMessage winner = signed("ORD-WIN", 101L, "req-win", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-WIN")).thenReturn(new ReservationSnapshot(
                "ORD-WIN", ReservationState.KAFKA_ACKED, 101L, "req-win", 0, 1L, 1, 1, 1L, 0, 0L, winner));
        assertEquals(Outcome.CREATED, service.consume(winner, 0, 0L));

        SeckillOrderMessage slotLoser = signed("ORD-LOSE-SLOT", 202L, "req-lose-slot", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-LOSE-SLOT")).thenReturn(null);
        assertEquals(Outcome.QUARANTINED, service.consume(slotLoser, 0, 1L));
        assertEquals("ORD-LOSE-SLOT", quarantineByCoord.get("0:1").orderId());
        assertEquals("ALLOCATION_CONFLICT", quarantineByCoord.get("0:1").quarantineReason());
        KafkaDurableReceiptView loserView = service.lookupByRequest(500L, 202L, "req-lose-slot");
        assertNotNull(loserView);
        assertEquals("QUARANTINED", loserView.state());
        assertEquals("ORD-LOSE-SLOT", loserView.orderId());

        SeckillOrderMessage reqLoser = signed("ORD-LOSE-REQ", 101L, "req-win", 1L, 2, 1);
        assertEquals(Outcome.QUARANTINED, service.consume(reqLoser, 0, 2L));
        assertEquals("REQUEST_KEY_ORDER_CONFLICT", quarantineByCoord.get("0:2").quarantineReason());

        when(reservations.findReservation(500L, "ORD-WIN")).thenReturn(null);
        SeckillOrderMessage idLoser = signed("ORD-WIN", 999L, "req-other", 1L, 3, 1);
        assertEquals(Outcome.QUARANTINED, service.consume(idLoser, 0, 3L));
        assertEquals("ORDER_ID_IDENTITY_CONFLICT", quarantineByCoord.get("0:3").quarantineReason());

        assertEquals(Outcome.QUARANTINED, service.consume(slotLoser, 0, 1L));
        assertEquals(1, ordersById.size());
        assertEquals(3, quarantineByCoord.size());
    }

    @Test
    void quarantinedReservationCannotCreateAnOrderOnReplayAfterRedisLoss() {
        SeckillOrderMessage message = signed("ORD-Q", 501L, "req-q", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-Q")).thenReturn(new ReservationSnapshot(
                "ORD-Q", ReservationState.QUARANTINED, 501L, "req-q", 0, 1L, 1, 1, 1L, 0, 50L, message));
        assertEquals(Outcome.QUARANTINED, service.consume(message, 0, 50L));
        String reason = quarantineByCoord.get("0:50").quarantineReason();
        assertEquals("RESERVATION_QUARANTINED", reason);
        when(reservations.findReservation(500L, "ORD-Q")).thenReturn(null);
        when(recordMapper.findAllocationQuarantineReason("ORD-Q", message.getAllocationSignature())).thenReturn(reason);
        assertEquals(Outcome.QUARANTINED, service.consume(message, 0, 51L));
        assertEquals(reason, quarantineByCoord.get("0:51").quarantineReason());
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
    }

    @Test
    void committedOrderWinsOverStaleRedisAndReleasedKeyCannotHideAnotherOrder() {
        SeckillOrderMessage message = signed("ORD-A", 101L, "req", 1L, 1, 1);
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(message, 0, 10L));
        when(reservations.findReservation(500L, "ORD-A")).thenReturn(new ReservationSnapshot(
                "ORD-A", ReservationState.QUARANTINED, 101L, "req", 0, 1L, 1, 1, 1L, 0, 10L, message));
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(message, 0, 10L));
        service.markReleasedOnCancel("ORD-A", 101L);
        SeckillOrderMessage other = signed("ORD-B", 101L, "req", 1L, 1, 2);
        assertEquals(Outcome.QUARANTINED, service.consume(other, 0, 12L));
        assertEquals("REQUEST_KEY_ORDER_CONFLICT", quarantineByCoord.get("0:12").quarantineReason());
    }

    @Test
    void databaseAndQuarantineFailuresPropagateToListener() {
        SeckillOrderMessage message = signed("ORD-DB", 101L, "req", 1L, 1, 1);
        when(recordMapper.findByOrderId("ORD-DB")).thenThrow(new DataAccessResourceFailureException("offline"));
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(message, 0, 0L));
        message.setAllocationSignature("0".repeat(64));
        doThrow(new DataAccessResourceFailureException("offline")).when(recordMapper).insertQuarantine(
                anyString(), anyLong(), anyLong(), anyString(), anyLong(), anyInt(), anyInt(), anyLong(),
                anyInt(), anyString(), anyInt(), anyLong(), anyString());
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(message, 0, 0L));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
    }

    @Test
    void duplicateReplayAfterUncommittedOffsetIsIdempotent() {
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 5, "run-1"));
        SeckillOrderMessage msg = signed("ORD-DUP", 501L, "req-dup", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-DUP")).thenReturn(new ReservationSnapshot(
                "ORD-DUP", ReservationState.KAFKA_ACKED, 501L, "req-dup", 0, 1L, 1, 1, 1L, 0, 40L, msg));

        assertEquals(Outcome.CREATED, service.consume(msg, 0, 40L));
        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(msg, 0, 40L));
        assertEquals(1, ordersById.size());
    }

    @Test
    void missingReservationDoesNotOverrideTheSeparateArbitrationMarker() {
        var loser = signed("LOSER", 501L, "key-b", 1L, 1, 1);
        var winner = signed("WINNER", 500L, "key-a", 1L, 1, 1);
        when(reservations.hasAllocationConflict(500L, "LOSER")).thenReturn(true);
        assertEquals(Outcome.QUARANTINED, service.consume(loser, 0, 9L));
        assertEquals("RESERVATION_QUARANTINED", quarantineByCoord.get("0:9").quarantineReason());
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(winner, 0, 8L));
        assertEquals(Outcome.QUARANTINED, service.consume(loser, 0, 9L));
        assertEquals(1, ordersById.size());
        assertNotNull(ordersById.get("WINNER"));
    }

    @Test
    void previouslyCommittedAuthorityWithAnInconsistentOrderStillHaltsReplay() {
        var message = signed("COMMITTED", 501L, "key", 1L, 1, 1);
        assertEquals(Outcome.MISSING_RESERVATION_RECOVERED, service.consume(message, 0, 9L));
        ordersById.get("COMMITTED").setActivityId(600L);
        assertThrows(IllegalStateException.class, () -> service.consume(message, 0, 9L));
        assertTrue(quarantineByCoord.isEmpty());
        assertEquals("CREATED", recordsByOrder.get("COMMITTED").state());
    }

    @Test
    void sameBuyerAndNumberCannotAdoptAnOrderFromAnotherActivity() {
        var old = new SeckillOrder();
        old.setOrderId("OTHER");
        old.setUserId(501L);
        old.setActivityId(600L);
        ordersById.put("OTHER", old);
        var message = signed("OTHER", 501L, "key", 1L, 1, 1);
        assertEquals(Outcome.QUARANTINED, service.consume(message, 0, 10L));
        assertEquals("ORDER_ID_IDENTITY_CONFLICT", quarantineByCoord.get("0:10").quarantineReason());
        assertTrue(recordsByOrder.isEmpty());
        assertEquals(600L, ordersById.get("OTHER").getActivityId());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void leanAllocationCheckUsesLeanProbeDirectSingleInsertAndPreservesReplayAndConflictReasons() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.lean-allocation-check", "true"));
        assertEquals(1.0, registry.get("mall.order.kafka_durable.lean_allocation_check").gauge().value());
        when(orderMapper.insertSingleStrict(any(SeckillOrder.class))).thenAnswer(inv -> {
            SeckillOrder o = inv.getArgument(0);
            ordersById.put(o.getOrderId(), o);
            return 1;
        });
        when(recordMapper.isNewAllocationLean(anyInt(), anyLong(), anyString(), anyLong(), anyLong())).thenReturn(true);
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 5, "run-1"));

        SeckillOrderMessage winner = signed("ORD-LEAN-1", 101L, "req-lean-1", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-LEAN-1")).thenReturn(new ReservationSnapshot(
                "ORD-LEAN-1", ReservationState.KAFKA_ACKED, 101L, "req-lean-1", 3, 1L, 1, 1, 1L, 0, 1L, winner));

        assertEquals(Outcome.CREATED, service.consume(winner, 0, 1L));
        verify(recordMapper, never()).isNewAllocation(anyInt(), anyLong(), anyString(), anyLong(), anyLong(), anyString());
        verify(orderMapper).insertSingleStrict(any(SeckillOrder.class));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        assertEquals(1.0, registry.get("mall.order.kafka_durable.lean_allocation_checks").counter().count());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.direct_single_inserts").counter().count());

        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(winner, 0, 1L));

        SeckillOrderMessage idConflict = signed("ORD-LEAN-1", 999L, "req-other", 1L, 2, 1);
        when(reservations.findReservation(500L, "ORD-LEAN-1")).thenReturn(new ReservationSnapshot(
                "ORD-LEAN-1", ReservationState.KAFKA_ACKED, 999L, "req-other", 3, 1L, 2, 1, 1L, 0, 2L, idConflict));
        assertEquals(Outcome.QUARANTINED, service.consume(idConflict, 0, 2L));
        assertEquals("ORDER_ID_IDENTITY_CONFLICT", quarantineByCoord.get("0:2").quarantineReason());

        SeckillOrderMessage reqConflict = signed("ORD-LEAN-2", 101L, "req-lean-1", 1L, 3, 1);
        when(reservations.findReservation(500L, "ORD-LEAN-2")).thenReturn(new ReservationSnapshot(
                "ORD-LEAN-2", ReservationState.KAFKA_ACKED, 101L, "req-lean-1", 3, 1L, 3, 1, 1L, 0, 3L, reqConflict));
        when(recordMapper.insert(eq("ORD-LEAN-2"), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyString(), any(), any(), any()))
                .thenThrow(new DuplicateKeyException("uk_kd_request"));
        assertEquals(Outcome.QUARANTINED, service.consume(reqConflict, 0, 3L));
        assertEquals("REQUEST_KEY_ORDER_CONFLICT", quarantineByCoord.get("0:3").quarantineReason());

        var batch = freshBatch();
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.lean-allocation-check", "true"));
        when(recordMapper.noBlockedAllocation(any())).thenReturn(true);
        when(orderMapper.insertBatchStrict(any())).thenReturn(2);
        assertTrue(service.tryCreateBatch(batch));
        verify(recordMapper).noBlockedAllocation(any());
        verify(recordMapper, never()).noReplayOrBlockedAllocation(any());
        assertFalse(service.tryCreateBatch(batch));

        var shardedEnv = new MockEnvironment()
                .withProperty("mall.order.kafka-durable.lean-allocation-check", "true");
        shardedEnv.setActiveProfiles("sharding");
        service.configureCombinedCheck(shardedEnv);
        assertEquals(0.0, registry.get("mall.order.kafka_durable.lean_allocation_check").gauge().value());
    }

    @Test
    void concurrentDuplicateKeyReconcilesInFreshTransactionSnapshotWithoutFalseQuarantine() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.lean-allocation-check", "true"));
        when(reservations.readMeta(500L)).thenReturn(new ActivityMeta("redis-kafka-durable", 1L, 5, "run-1"));
        SeckillOrderMessage winner = signed("ORD-RACE-1", 101L, "req-race-1", 1L, 1, 1);
        when(reservations.findReservation(500L, "ORD-RACE-1")).thenReturn(new ReservationSnapshot(
                "ORD-RACE-1", ReservationState.KAFKA_ACKED, 101L, "req-race-1", 3, 1L, 1, 1, 1L, 0, 1L, winner));

        DurableRecord committedRecord = new DurableRecord("ORD-RACE-1", 500L, 101L, "req-race-1",
                1L, 1, 1, 1L, 3, winner.getAllocationSignature(), "CREATED", 0, 1L, null);
        SeckillOrder committedOrder = new SeckillOrder();
        committedOrder.setOrderId("ORD-RACE-1");
        committedOrder.setUserId(101L);
        committedOrder.setActivityId(500L);
        committedOrder.setProductCode("SKU-1");
        committedOrder.setMerchantId(1L);
        committedOrder.setQuantity(1);
        committedOrder.setSeckillPrice(new BigDecimal("10.00"));
        committedOrder.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        committedOrder.setStatus(0);

        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var rolledBack = new java.util.concurrent.atomic.AtomicBoolean();
        org.mockito.Mockito.doAnswer(invocation -> {
            org.springframework.transaction.support.TransactionCallback<?> cb = invocation.getArgument(0);
            var status = new org.springframework.transaction.support.SimpleTransactionStatus();
            attempts.incrementAndGet();
            var result = cb.doInTransaction(status);
            if (attempts.get() == 1) {
                rolledBack.set(status.isRollbackOnly());
            }
            return result;
        }).when(tx).execute(any());
        when(recordMapper.isNewAllocationLean(0, 1L, "ORD-RACE-1", 500L, 101L)).thenReturn(true);
        when(recordMapper.insert(eq("ORD-RACE-1"), anyLong(), anyLong(), anyString(), anyLong(),
                anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyString(), any(), any(), any()))
                .thenThrow(new DuplicateKeyException("pk_order_id"));
        when(recordMapper.findByOrderId("ORD-RACE-1"))
                .thenAnswer(inv -> attempts.get() == 1 ? null : committedRecord);
        when(recordMapper.findByRequest(500L, 101L, "req-race-1"))
                .thenAnswer(inv -> attempts.get() == 1 ? null : committedRecord);
        when(orderMapper.findOwned("ORD-RACE-1", 101L))
                .thenAnswer(inv -> attempts.get() == 1 ? null : committedOrder);

        assertEquals(Outcome.IDEMPOTENT_REPLAY, service.consume(winner, 0, 1L));
        assertTrue(rolledBack.get());
        assertEquals(2, attempts.get());
        assertTrue(quarantineByCoord.isEmpty());
        verify(reservations, never()).pause(500L);
        verify(reservations, never()).recordQuarantine(anyLong(), anyString(), anyString());
    }
}
