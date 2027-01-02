package com.mall.order.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ActivityMeta;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationBatch;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.domain.model.DurableOrderBatch;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.KafkaDurableRecordMapper.DurableRecord;
import com.mall.order.mapper.KafkaDurableRecordMapper.ReplayProof;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
public class KafkaDurableOrderService {

    private static final int MAX_REASONABLE_STOCK = 10_000_000;

    private final SeckillOrderMapper orderMapper;
    private final KafkaDurableRecordMapper recordMapper;
    private final ReleasedReservationMapper releaseMapper;
    private final KafkaDurableReservationStore reservations;
    private final TransactionTemplate transactionTemplate;
    private final InternalServiceKey internalServiceKey;
    private final Counter deadlockRetries;
    private final Counter createdBatches;
    private final Counter batchedOrders;
    private final Counter pipelinedReads;
    private final Counter singletonReads;
    private final Counter singletonFallbacks;
    private final Counter batchCompletions;
    private final Counter completionFallbacks;
    private final Counter replayBatches;
    private final Counter leanAllocationChecks;
    private final Counter directSingleInserts;
    private final Map<String, Counter> metrics = new HashMap<>();
    private final Map<String, Timer> batchPhases = new HashMap<>();
    private final AtomicBoolean combinedReceiptRead = new AtomicBoolean();
    private volatile OrderResultReads resultReads;
    private volatile boolean combinedCheck;
    private volatile boolean leanAllocationCheck;
    private volatile boolean batchRedis;
    private volatile boolean sharded;
    private volatile int activityPartitions = KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS;
    private volatile int topicPartitions = KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS;

    @Autowired(required = false)
    void attachResultReads(OrderResultReads target) {
        resultReads = target;
    }

    @Autowired
    void configureCombinedCheck(Environment environment) {
        boolean singleDatabase = !environment.acceptsProfiles(Profiles.of("sharding"));
        sharded = !singleDatabase;
        combinedCheck = singleDatabase && environment.getProperty("mall.order.kafka-durable.combined-check", Boolean.class, true);
        leanAllocationCheck = combinedCheck
                && environment.getProperty("mall.order.kafka-durable.lean-allocation-check", Boolean.class, false);
        combinedReceiptRead.set(singleDatabase
                && environment.getProperty("mall.order.kafka-durable.combined-receipt-read", Boolean.class, false));
        batchRedis = environment.getProperty("mall.order.kafka-durable.batch-redis", Boolean.class, false);
        int configuredActivityPartitions = environment.getProperty(
                "mall.seckill.kafka-durable.activity-partitions", Integer.class,
                KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS);
        int configuredTopicPartitions = environment.getProperty(
                "mall.kafka.topic.partitions", Integer.class,
                KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        configurePartitioning(configuredActivityPartitions, configuredTopicPartitions);
        int limit = environment.getProperty("mall.order.kafka-durable.segment-limit", Integer.class, 16);
        if (limit > DurableOrderBatch.REDIS_CHUNK && (!combinedCheck || !batchRedis)) {
            throw new IllegalArgumentException("Large order segments require single-database combined-check and batch-redis");
        }
    }

    void configurePartitioning(int activityPartitions, int topicPartitions) {
        KafkaDurablePartitioning.requireValidActivityPartitions(activityPartitions, topicPartitions);
        this.activityPartitions = activityPartitions;
        this.topicPartitions = topicPartitions;
    }

    public KafkaDurableOrderService(
            SeckillOrderMapper orderMapper,
            KafkaDurableRecordMapper recordMapper,
            ReleasedReservationMapper releaseMapper,
            KafkaDurableReservationStore reservations,
            TransactionTemplate transactionTemplate,
            InternalServiceKey internalServiceKey,
            MeterRegistry registry) {
        this.orderMapper = orderMapper;
        this.recordMapper = recordMapper;
        this.releaseMapper = releaseMapper;
        this.reservations = reservations;
        this.transactionTemplate = transactionTemplate;
        this.internalServiceKey = internalServiceKey;
        deadlockRetries = registry.counter("mall.order.kafka_durable.batch_deadlock_retries");
        createdBatches = registry.counter("mall.order.kafka_durable.created_batches");
        batchedOrders = registry.counter("mall.order.kafka_durable.batched_orders");
        pipelinedReads = registry.counter("mall.order.kafka_durable.pipelined_reads");
        singletonReads = registry.counter("mall.order.kafka_durable.singleton_reads");
        singletonFallbacks = registry.counter("mall.order.kafka_durable.singleton_fallbacks");
        batchCompletions = registry.counter("mall.order.kafka_durable.batch_completions");
        completionFallbacks = registry.counter("mall.order.kafka_durable.completion_fallbacks");
        replayBatches = registry.counter("mall.order.kafka_durable.replay_batches");
        leanAllocationChecks = registry.counter("mall.order.kafka_durable.lean_allocation_checks");
        directSingleInserts = registry.counter("mall.order.kafka_durable.direct_single_inserts");
        registry.gauge("mall.order.kafka_durable.activity_partitions", this, service -> service.activityPartitions);
        registry.gauge("mall.order.kafka_durable.topic_partitions", this, service -> service.topicPartitions);
        registry.gauge("mall.order.kafka_durable.batch_redis_enabled", this, service -> service.batchRedis ? 1.0 : 0.0);
        registry.gauge("mall.order.kafka_durable.lean_allocation_check", this, service -> service.leanAllocationCheck ? 1.0 : 0.0);
        registry.gauge("mall.order.kafka_durable.combined_receipt_read", combinedReceiptRead, flag -> flag.get() ? 1.0 : 0.0);
        for (String phase : List.of("prepare", "begin", "check", "allocation", "orders", "finish", "redis")) {
            batchPhases.put(phase, registry.timer("mall.order.kafka_durable.batch.phase", "phase", phase));
        }
        for (String outcome : List.of(
                "created", "idempotent_replay", "ignored_released",
                "missing_reservation_recovered", "quarantined", "invalid_credential")) {
            metrics.put(outcome, registry.counter("mall.order.kafka_durable.consume", "outcome", outcome));
        }
    }

    public enum Outcome {
        CREATED,
        IDEMPOTENT_REPLAY,
        IGNORED_RELEASED,
        MISSING_RESERVATION_RECOVERED,
        QUARANTINED
    }

    private static final class BatchTiming {
        private final long started = System.nanoTime();
        private long prepared;
        private long opened;
        private long checked;
        private long allocated;
        private long inserted;
        private long committed;

        private void record(Map<String, Timer> phases, long finished) {
            phases.get("prepare").record(prepared - started, TimeUnit.NANOSECONDS);
            phases.get("begin").record(opened - prepared, TimeUnit.NANOSECONDS);
            phases.get("check").record(checked - opened, TimeUnit.NANOSECONDS);
            phases.get("allocation").record(allocated - checked, TimeUnit.NANOSECONDS);
            phases.get("orders").record(inserted - allocated, TimeUnit.NANOSECONDS);
            phases.get("finish").record(committed - inserted, TimeUnit.NANOSECONDS);
            phases.get("redis").record(finished - committed, TimeUnit.NANOSECONDS);
        }
    }

    public boolean tryCreateBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        return tryCreateBatch(records, null);
    }

    public boolean tryCreateBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records, KafkaOrderTiming.Delivery delivery) {
        var timing = new BatchTiming();
        if (!eligibleBatch(records, false)) {
            return false;
        }
        List<DurableRecord> allocations = new ArrayList<>(records.size());
        List<SeckillOrder> orders = new ArrayList<>(records.size());
        for (var record : records) {
            var message = record.value();
            allocations.add(new DurableRecord(message.getOrderId(), message.getActivityId(), message.getUserId(),
                    message.getRequestKey(), message.getAdmissionEpoch(), message.getAllocationSlot(),
                    message.getAllocationVersion(), message.getAllocationSeq(), message.getStockBucket(),
                    message.getAllocationSignature(), "CREATED", record.partition(), record.offset(), null));
            orders.add(buildOrder(message));
        }
        try {
            timing.prepared = System.nanoTime();
            if (!commitFreshBatch(records, allocations, orders, timing)) {
                return false;
            }
        } catch (DuplicateKeyException duplicate) {
            return false;
        }
        timing.committed = System.nanoTime();
        if (delivery != null) {
            delivery.committed(records.size());
        }
        increment(createdBatches, 1);
        increment(batchedOrders, records.size());
        increment(metrics.get("created"), records.size());
        completeCommittedBatch(records);
        try {
            timing.record(batchPhases, System.nanoTime());
        } catch (RuntimeException ignored) {
        }
        return true;
    }

    private void completeCommittedBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        if (resultReads != null) {
            for (var record : records) {
                var item = record.value();
                signalCreation(item.getActivityId(), item.getUserId(), item.getOrderId());
            }
        }
        for (int start = 0; start < records.size(); start += DurableOrderBatch.REDIS_CHUNK) {
            int end = Math.min(records.size(), start + DurableOrderBatch.REDIS_CHUNK);
            completeChunk(records.subList(start, end));
        }
    }

    private void signalCreation(long activityId, long userId, String orderId) {
        var reads = resultReads;
        if (reads != null) {
            afterOrderCommit(() -> reads.committed(activityId, userId, orderId));
        }
    }

    private void completeChunk(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        if (batchRedis) {
            var messages = records.stream().map(ConsumerRecord::value).toList();
            try {
                if (reservations.completeBatch(messages.get(0).getActivityId(), messages)) {
                    increment(batchCompletions, 1);
                    return;
                }
            } catch (RuntimeException unavailable) {
                log.debug("Unconfirmed batch completion after database commit", unavailable);
            }
            increment(completionFallbacks, 1);
        }
        for (var record : records) {
            var message = record.value();
            completeRedisSafely(message.getActivityId(), message.getUserId(), message.getRequestKey(),
                    message.getOrderId(), message.getAdmissionEpoch(), message.getAllocationSlot(), message.getAllocationVersion());
        }
    }

    public boolean tryReconcileBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records) {
        if (!batchRedis || !eligibleBatch(records, true)) {
            return false;
        }
        var messages = records.stream().map(ConsumerRecord::value).toList();
        var proofs = recordMapper.replayProofs(messages);
        if (proofs.size() != records.size()) {
            return false;
        }
        var indexed = new HashMap<String, ReplayProof>();
        for (var proof : proofs) {
            if (indexed.putIfAbsent(proof.orderId(), proof) != null) {
                return false;
            }
        }
        for (var record : records) {
            if (!matchesReplay(indexed.get(record.value().getOrderId()), record)) {
                return false;
            }
        }
        increment(metrics.get("idempotent_replay"), records.size());
        increment(replayBatches, 1);
        completeCommittedBatch(records);
        return true;
    }

    private static boolean matchesReplay(ReplayProof proof, ConsumerRecord<String, SeckillOrderMessage> record) {
        var message = record.value();
        return proof != null && "CREATED".equals(proof.state())
                && proof.partition() == record.partition() && proof.offset() == record.offset()
                && message.getOrderId().equals(proof.allocationId())
                && message.getActivityId() == proof.activityId() && message.getUserId() == proof.userId()
                && message.getRequestKey().equals(proof.requestKey())
                && message.getAdmissionEpoch() == proof.epoch() && message.getAllocationSlot() == proof.slot()
                && message.getAllocationVersion() == proof.version() && message.getAllocationSeq() == proof.sequence()
                && message.getStockBucket() == proof.bucket() && message.getAllocationSignature().equals(proof.signature())
                && message.getProductCode().equals(proof.productCode()) && Objects.equals(message.getMerchantId(), proof.merchantId())
                && message.getQuantity() == proof.quantity() && proof.price() != null && message.getSeckillPrice().compareTo(proof.price()) == 0
                && proof.orderBucket() == SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET;
    }

    private boolean eligibleBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records, boolean replay) {
        if (!combinedCheck || records == null || records.size() < 2 || records.size() != DurableOrderBatch.prefixSize(records.size())
                || records.size() > DurableOrderBatch.REDIS_CHUNK && !batchRedis
                || TransactionSynchronizationManager.isActualTransactionActive()) {
            return false;
        }
        var first = records.get(0);
        if (first == null || first.topic() == null || first.topic().isBlank() || first.partition() < 0
                || first.value() == null || first.value().getActivityId() == null) {
            return false;
        }
        long activityId = first.value().getActivityId();
        Set<Long> buyers = new HashSet<>();
        Set<String> orders = new HashSet<>();
        Set<Integer> slots = new HashSet<>();
        long previousOffset = -1;
        for (var record : records) {
            if (record == null || !first.topic().equals(record.topic()) || first.partition() != record.partition()
                    || record.offset() <= previousOffset) {
                return false;
            }
            var message = record.value();
            if (!KafkaDurableCredential.verify(internalServiceKey.value(), message, Integer.MAX_VALUE)
                    || activityId != message.getActivityId() || !buyers.add(message.getUserId())
                    || !orders.add(message.getOrderId()) || !slots.add(message.getAllocationSlot())) {
                return false;
            }
            if (activityPartitions > 1 && !KafkaDurablePartitioning.matchesOwnership(
                    activityId, message.getUserId(), message.getAllocationSlot(), record.partition(),
                    activityPartitions, topicPartitions)) {
                return false;
            }
            previousOffset = record.offset();
        }
        try {
            ActivityMeta meta = null;
            for (int start = 0; start < records.size(); start += DurableOrderBatch.REDIS_CHUNK) {
                int end = Math.min(start + DurableOrderBatch.REDIS_CHUNK, records.size());
                var chunk = records.subList(start, end);
                var batch = batchRedis ? reservations.readBatch(activityId,
                        chunk.stream().map(row -> row.value().getOrderId()).toList()) : null;
                if (batchRedis && (batch == null || batch.snapshots() == null || batch.snapshots().size() != chunk.size())) {
                    return false;
                }
                ActivityMeta observed = batch == null ? reservations.readMeta(activityId) : batch.meta();
                if (observed == null || !"redis-kafka-durable".equals(observed.mode()) || observed.totalStock() < 1
                        || observed.runId() == null || observed.runId().isBlank() || meta != null && !meta.equals(observed)) {
                    return false;
                }
                meta = observed;
                for (int i = 0; i < chunk.size(); i++) {
                    var record = chunk.get(i);
                    var snapshot = batch == null ? reservations.findReservation(activityId, record.value().getOrderId())
                            : batch.snapshots().get(i);
                    if (!matchesBatchSnapshot(record, snapshot, meta, replay)) {
                        return false;
                    }
                }
                if (batch != null) {
                    increment(pipelinedReads, 1);
                }
            }
        } catch (DataAccessException | IllegalStateException unavailable) {
            return false;
        }
        return true;
    }

    private static boolean matchesPayload(ReservationSnapshot snapshot, SeckillOrderMessage message) {
        var stored = snapshot.message();
        if (stored == null || stored.getAllocationSignature() != null) {
            return message.equals(stored);
        }
        if (snapshot.partition() != -1 || snapshot.offset() != -1
                || snapshot.state() != ReservationState.RESERVED_PENDING && snapshot.state() != ReservationState.ORDER_CREATED
                || !Objects.equals(snapshot.seq(), message.getAllocationSeq())
                || !Objects.equals(snapshot.bucket(), message.getStockBucket())) {
            return false;
        }
        var original = message.copy();
        original.setAdmissionEpoch(null);
        original.setAllocationSlot(null);
        original.setAllocationVersion(null);
        original.setAllocationSeq(null);
        original.setStockBucket(null);
        original.setAllocationSignature(null);
        return original.equals(stored);
    }

    private static boolean matchesBatchSnapshot(ConsumerRecord<String, SeckillOrderMessage> record,
            ReservationSnapshot snapshot, ActivityMeta meta, boolean replay) {
        var message = record.value();
        if (message.getProductCode() == null || message.getProductCode().isBlank()
                || message.getQuantity() == null || message.getQuantity() < 1 || message.getSeckillPrice() == null
                || snapshot == null || !message.getOrderId().equals(snapshot.orderId())
                || !matchesPayload(snapshot, message) || snapshot.seq() < 1 || snapshot.bucket() < 0
                || !Objects.equals(snapshot.seq(), message.getAllocationSeq())
                || !Objects.equals(snapshot.bucket(), message.getStockBucket())
                || reservationConflict(snapshot, meta, message) != null) {
            return false;
        }
        boolean pending = snapshot.partition() == -1 && snapshot.offset() == -1;
        boolean original = snapshot.partition() == record.partition() && snapshot.offset() == record.offset();
        if (replay && snapshot.state() == ReservationState.ORDER_CREATED) {
            return pending || original;
        }
        return snapshot.state() == ReservationState.RESERVED_PENDING && pending
                || snapshot.state() == ReservationState.KAFKA_ACKED && original;
    }

    private boolean commitFreshBatch(List<ConsumerRecord<String, SeckillOrderMessage>> records,
                                     List<DurableRecord> allocations, List<SeckillOrder> orders, BatchTiming timing) {
        try {
            return Boolean.TRUE.equals(transactionTemplate.execute(tx -> insertFreshBatch(allocations, orders, timing)));
        } catch (DataAccessException failure) {
            if (!(failure.getMostSpecificCause() instanceof SQLException sql)
                    || sql.getErrorCode() != 1213 || !"40001".equals(sql.getSQLState())) {
                throw failure;
            }
            if (!eligibleBatch(records, false)) {
                return false;
            }
            increment(deadlockRetries, 1);
            return Boolean.TRUE.equals(transactionTemplate.execute(tx -> insertFreshBatch(allocations, orders, timing)));
        }
    }

    private boolean insertFreshBatch(List<DurableRecord> allocations, List<SeckillOrder> orders, BatchTiming timing) {
        timing.opened = System.nanoTime();
        boolean clear = leanAllocationCheck
                ? recordMapper.noBlockedAllocation(allocations)
                : recordMapper.noReplayOrBlockedAllocation(allocations);
        if (!clear) {
            return false;
        }
        if (leanAllocationCheck) {
            increment(leanAllocationChecks, 1);
        }
        timing.checked = System.nanoTime();
        if (recordMapper.insertCreatedBatch(allocations) != allocations.size()) {
            throw new IllegalStateException("Unexpected durable allocation insert count");
        }
        timing.allocated = System.nanoTime();
        if (orderMapper.insertBatchStrict(orders) != orders.size()) {
            throw new IllegalStateException("Unexpected durable order batch insert count");
        }
        timing.inserted = System.nanoTime();
        return true;
    }

    public Outcome consume(SeckillOrderMessage message, Integer partition, Long offset) {
        return consume(message, partition, offset, null);
    }

    public Outcome consume(SeckillOrderMessage message, Integer partition, Long offset, KafkaOrderTiming.Delivery delivery) {
        if (message == null || message.getActivityId() == null || message.getUserId() == null
                || message.getOrderId() == null || message.getOrderId().isBlank()
                || message.getRequestKey() == null || message.getRequestKey().isBlank()
                || partition == null || partition < 0 || offset == null || offset < 0L) {
            recordMetric("invalid_credential");
            throw new IllegalArgumentException("Incomplete kafka durable order message or missing Kafka coordinates");
        }
        if (TransactionSynchronizationManager.isActualTransactionActive() && !TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("Order confirmation requires transaction synchronization");
        }
        long activityId = message.getActivityId();
        long userId = message.getUserId();
        String orderId = message.getOrderId();
        String requestKey = message.getRequestKey();

        ReservationSnapshot snapshot = null;
        ActivityMeta meta = null;
        boolean redisMissingOrUnavailable = false;
        boolean allocationConflict = false;
        try {
            ReservationBatch pair = batchRedis ? readSingleton(activityId, orderId) : null;
            snapshot = pair == null ? reservations.findReservation(activityId, orderId) : pair.snapshots().get(0);
            meta = pair == null ? reservations.readMeta(activityId) : pair.meta();
            if (snapshot == null) {
                redisMissingOrUnavailable = true;
                allocationConflict = reservations.hasAllocationConflict(activityId, orderId);
            }
        } catch (DataAccessException | IllegalStateException redisUnavailable) {
            redisMissingOrUnavailable = true;
            log.warn("Redis unavailable while verifying kafka durable reservation activityId={} orderId={}",
                    activityId, orderId, redisUnavailable);
        }

        boolean signatureValid = KafkaDurableCredential.verify(internalServiceKey.value(), message, Integer.MAX_VALUE);
        if (!signatureValid) {
            recordMetric("invalid_credential");
            quarantineMessage(message, partition, offset, "INVALID_ALLOCATION_SIGNATURE");
            pauseActivitySafely(activityId);
            return Outcome.QUARANTINED;
        }
        if (activityPartitions > 1 && !KafkaDurablePartitioning.matchesOwnership(
                activityId, userId, message.getAllocationSlot(), partition, activityPartitions, topicPartitions)) {
            quarantineMessage(message, partition, offset, "PARTITION_OWNERSHIP_CONFLICT");
            pauseActivitySafely(activityId);
            return Outcome.QUARANTINED;
        }
        String reservationConflict = allocationConflict ? "RESERVATION_QUARANTINED"
                : reservationConflict(snapshot, meta, message);

        if (redisMissingOrUnavailable) {
            pauseActivitySafely(activityId);
        }

        Outcome outcome = persistOrderWithAuthority(message, new DeliveryEvidence(partition, offset,
                redisMissingOrUnavailable, reservationConflict, snapshot));
        if (outcome == Outcome.CREATED || outcome == Outcome.IDEMPOTENT_REPLAY
                || outcome == Outcome.MISSING_RESERVATION_RECOVERED) {
            long epoch = message.getAdmissionEpoch();
            int slot = message.getAllocationSlot();
            int version = message.getAllocationVersion();
            signalCreation(activityId, userId, orderId);
            afterOrderCommit(() -> {
                if (outcome != Outcome.IDEMPOTENT_REPLAY) {
                    recordCreation(outcome, delivery);
                }
                completeRedisSafely(activityId, userId, requestKey, orderId, epoch, slot, version);
            });
        }
        return outcome;
    }

    private ReservationBatch readSingleton(long activityId, String orderId) {
        try {
            var pair = reservations.readBatch(activityId, List.of(orderId));
            if (pair != null && pair.meta() != null && pair.snapshots().size() == 1
                    && orderId.equals(pair.snapshots().get(0).orderId())) {
                increment(singletonReads, 1);
                return pair;
            }
        } catch (DataAccessException | IllegalStateException unavailable) {
            log.debug("Reservation pipeline unavailable, rechecking order individually", unavailable);
        }
        increment(singletonFallbacks, 1);
        return null;
    }

    public static void afterOrderCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    private void recordCreation(Outcome outcome, KafkaOrderTiming.Delivery delivery) {
        if (delivery != null) {
            delivery.committed(1);
        }
        recordMetric(outcome == Outcome.CREATED ? "created" : "missing_reservation_recovered");
    }

    private static String reservationConflict(ReservationSnapshot snapshot, ActivityMeta meta, SeckillOrderMessage message) {
        if (meta != null && !Objects.equals(meta.epoch(), message.getAdmissionEpoch())) {
            return "EPOCH_MISMATCH";
        }
        int stockCeiling = meta != null && meta.totalStock() > 0 ? meta.totalStock() : MAX_REASONABLE_STOCK;
        if (message.getAllocationSlot() > stockCeiling) {
            return "ALLOCATION_OUT_OF_RANGE";
        }
        if (snapshot == null) {
            return null;
        }
        if (snapshot.userId() != message.getUserId() || !Objects.equals(snapshot.requestKey(), message.getRequestKey())
                || snapshot.epoch() != message.getAdmissionEpoch() || snapshot.slot() != message.getAllocationSlot()
                || snapshot.version() != message.getAllocationVersion()) {
            return "RESERVATION_METADATA_MISMATCH";
        }
        if (snapshot.state() == ReservationState.QUARANTINED) {
            return "RESERVATION_QUARANTINED";
        }
        return snapshot.state() == ReservationState.RELEASED ? "UNCONFIRMED_RELEASE" : null;
    }

    private record DeliveryEvidence(int partition, long offset, boolean missing, String conflict, ReservationSnapshot snapshot) {
        private boolean provesOriginalDelivery(DurableRecord record, SeckillOrderMessage message) {
            return conflict == null && record.orderId().equals(message.getOrderId())
                    && Objects.equals(record.kafkaPartition(), partition) && Objects.equals(record.kafkaOffset(), offset)
                    && Objects.equals(message.getAllocationSeq(), record.allocationSeq())
                    && Objects.equals(message.getStockBucket(), record.stockBucket())
                    && Objects.equals(message.getAllocationSignature(), record.allocationSig())
                    && message.getProductCode() != null && !message.getProductCode().isBlank()
                    && message.getQuantity() != null && message.getQuantity() > 0 && message.getSeckillPrice() != null
                    && (snapshot == null || matchesPayload(snapshot, message));
        }
    }

    private Outcome persistOrderWithAuthority(SeckillOrderMessage message, DeliveryEvidence delivery) {
        int partition = delivery.partition();
        long offset = delivery.offset();
        boolean missingReservation = delivery.missing();
        String reservationConflict = delivery.conflict();
        long activityId = message.getActivityId();
        long userId = message.getUserId();
        String orderId = message.getOrderId();
        String requestKey = message.getRequestKey();
        String[] conflictReason = new String[1];
        boolean outerTransaction = TransactionSynchronizationManager.isActualTransactionActive();
        boolean[] duplicateRetry = new boolean[1];
        boolean[] duplicateInserted = new boolean[1];
        Outcome outcome = transactionTemplate.execute(tx -> {
            boolean fresh = combinedCheck && !missingReservation && reservationConflict == null
                    && (leanAllocationCheck
                    ? recordMapper.isNewAllocationLean(partition, offset, orderId, activityId, userId)
                    : recordMapper.isNewAllocation(partition, offset, orderId, activityId, userId, requestKey));
            if (fresh && leanAllocationCheck) {
                increment(leanAllocationChecks, 1);
            }
            if (!fresh) {
                if (recordMapper.findQuarantineByCoordinate(partition, offset) != null) {
                    return Outcome.QUARANTINED;
                }
                DurableRecord existingById = recordMapper.findByOrderId(orderId);
                if (existingById != null) {
                    return reconcileExistingRecord(existingById, message, delivery, conflictReason);
                }
                DurableRecord existingByRequest = recordMapper.findByRequest(activityId, userId, requestKey);
                if (existingByRequest != null) {
                    if (existingByRequest.orderId().equals(orderId)) {
                        return reconcileExistingRecord(existingByRequest, message, delivery, conflictReason);
                    }
                    conflictReason[0] = "REQUEST_KEY_ORDER_CONFLICT";
                    return null;
                }
                if (releaseMapper.find(userId, activityId, orderId) != null) {
                    recordMetric("ignored_released");
                    return Outcome.IGNORED_RELEASED;
                }
                if (reservationConflict != null) {
                    conflictReason[0] = reservationConflict;
                    return null;
                }
                String priorQuarantine = recordMapper.findAllocationQuarantineReason(orderId, message.getAllocationSignature());
                if (priorQuarantine != null) {
                    conflictReason[0] = priorQuarantine;
                    return null;
                }
            }
            boolean inserted = false;
            try {
                if (insertCreatedRecord(message, partition, offset) != 1) {
                    throw new IllegalStateException("Unexpected durable allocation insert count");
                }
                inserted = true;
                insertOrderIfAbsent(message, fresh);
                return missingReservation ? Outcome.MISSING_RESERVATION_RECOVERED : Outcome.CREATED;
            } catch (OrderTermsConflict conflict) {
                tx.setRollbackOnly();
                conflictReason[0] = "ORDER_ID_IDENTITY_CONFLICT";
                return null;
            } catch (DuplicateKeyException duplicate) {
                if (!outerTransaction) {
                    tx.setRollbackOnly();
                    duplicateRetry[0] = true;
                    duplicateInserted[0] = inserted;
                    return null;
                }
                return resolveDuplicateAllocation(inserted, message, delivery, conflictReason, tx);
            }
        });
        if (duplicateRetry[0]) {
            outcome = transactionTemplate.execute(tx ->
                    resolveDuplicateAllocation(duplicateInserted[0], message, delivery, conflictReason, tx));
        }
        if (outcome == null) {
            String reason = conflictReason[0] == null ? "ALLOCATION_CONFLICT" : conflictReason[0];
            quarantineMessage(message, partition, offset, reason);
            pauseActivitySafely(activityId);
            return Outcome.QUARANTINED;
        }
        return outcome;
    }

    private Outcome resolveDuplicateAllocation(boolean inserted, SeckillOrderMessage message,
            DeliveryEvidence delivery, String[] conflictReason, TransactionStatus tx) {
        if (!inserted) {
            DurableRecord concurrent = recordMapper.findByOrderId(message.getOrderId());
            if (concurrent != null) {
                if (matchesIdentity(concurrent, message)) {
                    return reconcileExistingRecord(concurrent, message, delivery, conflictReason);
                }
                tx.setRollbackOnly();
                conflictReason[0] = "ORDER_ID_IDENTITY_CONFLICT";
                return null;
            }
            DurableRecord byRequest = recordMapper.findByRequest(
                    message.getActivityId(), message.getUserId(), message.getRequestKey());
            if (byRequest != null) {
                if (byRequest.orderId().equals(message.getOrderId())) {
                    Outcome resolved = reconcileExistingRecord(byRequest, message, delivery, conflictReason);
                    if (resolved == null) {
                        tx.setRollbackOnly();
                    }
                    return resolved;
                }
                tx.setRollbackOnly();
                conflictReason[0] = "REQUEST_KEY_ORDER_CONFLICT";
                return null;
            }
        } else {
            SeckillOrder stored = orderMapper.findOwned(message.getOrderId(), message.getUserId());
            if (stored != null) {
                try {
                    verifyOrder(stored, message);
                } catch (OrderTermsConflict conflict) {
                    tx.setRollbackOnly();
                    conflictReason[0] = "ORDER_ID_IDENTITY_CONFLICT";
                    return null;
                }
            }
        }
        tx.setRollbackOnly();
        conflictReason[0] = "ALLOCATION_CONFLICT";
        return null;
    }

    private int insertCreatedRecord(SeckillOrderMessage message, int partition, long offset) {
        long seq = message.getAllocationSeq() == null || message.getAllocationSeq() < 1L ? 1L : message.getAllocationSeq();
        int bucket = message.getStockBucket() == null || message.getStockBucket() < 0 ? 0 : message.getStockBucket();
        return recordMapper.insert(message.getOrderId(), message.getActivityId(), message.getUserId(), message.getRequestKey(),
                message.getAdmissionEpoch(), message.getAllocationSlot(), message.getAllocationVersion(), seq, bucket,
                message.getAllocationSignature(), "CREATED", partition, offset, null);
    }

    private void insertOrderIfAbsent(SeckillOrderMessage message, boolean fresh) {
        SeckillOrder existingOrder = fresh ? null : orderMapper.findOwned(message.getOrderId(), message.getUserId());
        if (existingOrder != null) {
            verifyOrder(existingOrder, message);
            return;
        }
        SeckillOrder order = buildOrder(message);
        try {
            int written = leanAllocationCheck ? orderMapper.insertSingleStrict(order) : orderMapper.insert(order);
            if (written != 1) {
                throw new IllegalStateException("Unexpected durable order insert count");
            }
            if (leanAllocationCheck) {
                increment(directSingleInserts, 1);
            }
        } catch (DuplicateKeyException duplicate) {
            SeckillOrder stored = orderMapper.findOwned(message.getOrderId(), message.getUserId());
            if (stored == null) {
                throw duplicate;
            }
            verifyOrder(stored, message);
        }
    }

    private static SeckillOrder buildOrder(SeckillOrderMessage message) {
        SeckillOrder order = new SeckillOrder();
        order.setOrderId(message.getOrderId());
        order.setUserId(message.getUserId());
        order.setActivityId(message.getActivityId());
        order.setProductCode(message.getProductCode());
        order.setMerchantId(message.getMerchantId());
        order.setProductName(message.getProductName());
        order.setSeckillPrice(message.getSeckillPrice());
        Integer qty = message.getQuantity() == null ? Integer.valueOf(1) : message.getQuantity();
        order.setQuantity(qty);
        BigDecimal price = message.getSeckillPrice() == null ? BigDecimal.ZERO : message.getSeckillPrice();
        BigDecimal total = price.multiply(BigDecimal.valueOf(qty));
        order.setTotalAmount(total);
        order.setDiscountAmount(BigDecimal.ZERO);
        order.setPayAmount(total);
        order.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        order.setStatus(0);
        order.setStockRestored(0);
        order.setEventFlags(1);
        order.setCreateTime(message.getCreateTime() == null ? LocalDateTime.now() : message.getCreateTime());
        return order;
    }

    private Outcome reconcileExistingRecord(DurableRecord existing, SeckillOrderMessage message,
            DeliveryEvidence delivery, String[] conflictReason) {
        if (!matchesIdentity(existing, message)) {
            conflictReason[0] = "ORDER_ID_IDENTITY_CONFLICT";
            return null;
        }
        if ("RELEASED".equals(existing.state())) {
            recordMetric("ignored_released");
            return Outcome.IGNORED_RELEASED;
        }
        if ("QUARANTINED".equals(existing.state())) {
            recordMetric("quarantined");
            return Outcome.QUARANTINED;
        }
        SeckillOrder order = orderMapper.findOwned(message.getOrderId(), message.getUserId());
        if (!"CREATED".equals(existing.state())) {
            throw new IllegalStateException("Unexpected durable order state");
        }
        if (sharded && order == null) {
            return restoreMissingOrder(existing, message, delivery);
        }
        verifyOrder(order, message);
        recordMetric("idempotent_replay");
        return Outcome.IDEMPOTENT_REPLAY;
    }

    private Outcome restoreMissingOrder(DurableRecord existing, SeckillOrderMessage message, DeliveryEvidence delivery) {
        if (!delivery.provesOriginalDelivery(existing, message)
                || !existing.equals(recordMapper.lockByOrderId(existing.orderId()))
                || releaseMapper.find(existing.userId(), existing.activityId(), existing.orderId()) != null
                || recordMapper.findAllocationQuarantineReason(existing.orderId(), existing.allocationSig()) != null) {
            throw new IllegalStateException("Missing sharded order requires its original active allocation");
        }
        insertOrderIfAbsent(message, true);
        return delivery.missing() ? Outcome.MISSING_RESERVATION_RECOVERED : Outcome.CREATED;
    }

    private static final class OrderTermsConflict extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        OrderTermsConflict() {
            super("Committed allocation and order disagree");
        }
    }

    private static void verifyOrder(SeckillOrder order, SeckillOrderMessage message) {
        if (order == null || !Objects.equals(order.getActivityId(), message.getActivityId())
                || !Objects.equals(order.getUserId(), message.getUserId())
                || !Objects.equals(order.getOrderId(), message.getOrderId())
                || !Objects.equals(order.getStockBucket(), SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET)
                || !Objects.equals(order.getProductCode(), message.getProductCode())
                || !Objects.equals(order.getMerchantId(), message.getMerchantId())
                || !Objects.equals(order.getQuantity(), message.getQuantity())
                || order.getSeckillPrice() == null || message.getSeckillPrice() == null
                || order.getSeckillPrice().compareTo(message.getSeckillPrice()) != 0) {
            throw new OrderTermsConflict();
        }
    }

    private void quarantineMessage(SeckillOrderMessage message, Integer partition, Long offset, String reason) {
        recordMetric("quarantined");
        try {
            reservations.recordQuarantine(message.getActivityId(), message.getOrderId(), reason);
        } catch (RuntimeException ignored) {
            log.warn("Unable to record Redis quarantine marker activityId={} orderId={} reason={}",
                    message.getActivityId(), message.getOrderId(), reason);
        }
        quarantineUnsafeRecord(message, partition, offset, reason);
    }

    private void quarantineUnsafeRecord(SeckillOrderMessage message, Integer partition, Long offset, String reason) {
        long epoch = message.getAdmissionEpoch() == null || message.getAdmissionEpoch() < 1L ? 1L : message.getAdmissionEpoch();
        int slot = message.getAllocationSlot() == null || message.getAllocationSlot() < 1 ? 1 : message.getAllocationSlot();
        int version = message.getAllocationVersion() == null || message.getAllocationVersion() < 1 ? 1 : message.getAllocationVersion();
        long seq = message.getAllocationSeq() == null || message.getAllocationSeq() < 1L
                ? 1L : message.getAllocationSeq();
        int redisBucket = message.getStockBucket() == null || message.getStockBucket() < 0
                ? 0 : message.getStockBucket();
        String sig = message.getAllocationSignature() != null && message.getAllocationSignature().length() == 64
                ? message.getAllocationSignature() : "0".repeat(64);
        transactionTemplate.executeWithoutResult(tx -> {
            if (recordMapper.findQuarantineByCoordinate(partition, offset) != null) {
                return;
            }
            try {
                int inserted = recordMapper.insertQuarantine(message.getOrderId(), message.getActivityId(), message.getUserId(),
                        message.getRequestKey(), epoch, slot, version, seq, redisBucket, sig,
                        partition, offset, reason);
                if (inserted != 1) {
                    throw new IllegalStateException("Unexpected durable quarantine insert count");
                }
            } catch (DuplicateKeyException duplicate) {
                if (recordMapper.findQuarantineByCoordinate(partition, offset) == null) {
                    throw duplicate;
                }
            }
        });
    }

    public KafkaDurableReceiptView lookupByRequest(long activityId, long userId, String requestKey) {
        if (combinedReceiptRead.get()) {
            return recordMapper.findReceiptByRequest(activityId, userId, requestKey);
        }
        DurableRecord record = recordMapper.findByRequest(activityId, userId, requestKey);
        if (record == null) {
            record = recordMapper.findQuarantineByRequest(activityId, userId, requestKey);
        }
        if (record == null) {
            return null;
        }
        if (sharded && "CREATED".equals(record.state())
                && orderMapper.findByReceipt(activityId, userId, record.orderId()) == null) {
            return new KafkaDurableReceiptView(record.orderId(), "PENDING", record.admissionEpoch(),
                    record.allocationSlot(), record.allocationVersion(), record.kafkaPartition(), record.kafkaOffset(), null);
        }
        return new KafkaDurableReceiptView(
                record.orderId(),
                record.state(),
                record.admissionEpoch(),
                record.allocationSlot(),
                record.allocationVersion(),
                record.kafkaPartition(),
                record.kafkaOffset(),
                record.quarantineReason());
    }

    public boolean readyToClose(long activityId, long sequence, long outstanding) {
        return sequence >= 0 && outstanding >= 0 && outstanding <= sequence
                && recordMapper.completeHistory(activityId, sequence)
                && recordMapper.countQuarantineLog(activityId) == 0
                && recordMapper.countCreated(activityId) <= outstanding
                && orderMapper.outstandingStockCountForCutover(activityId) == outstanding;
    }

    public boolean confirmStockReturn(SeckillOrderMessage event) {
        DurableRecord record = recordMapper.findByOrderId(event.getOrderId());
        if (record == null || !"RELEASED".equals(record.state())
                || !Objects.equals(event.getUserId(), record.userId())
                || !Objects.equals(event.getActivityId(), record.activityId())
                || !Objects.equals(event.getRequestKey(), record.requestKey())
                || !Objects.equals(event.getAdmissionEpoch(), record.admissionEpoch())
                || !Objects.equals(event.getAllocationSlot(), record.allocationSlot())
                || !Objects.equals(event.getAllocationVersion(), record.allocationVersion())
                || !Objects.equals(event.getStockBucket(), record.stockBucket())) {
            return false;
        }
        if (orderMapper.markStockRestored(record.orderId(), record.userId()) == 1) {
            return true;
        }
        var order = orderMapper.findByReceipt(record.activityId(), record.userId(), record.orderId());
        return order != null && Integer.valueOf(2).equals(order.getStatus())
                && Integer.valueOf(1).equals(order.getStockRestored());
    }

    public int countRecordedForActivity(long activityId) {
        long maxSeq = Math.max(recordMapper.maxSeqForActivity(activityId), recordMapper.maxQuarantineSeqForActivity(activityId));
        int count = recordMapper.countAny(activityId) + recordMapper.countQuarantineLog(activityId);
        return Math.toIntExact(Math.max(count, maxSeq));
    }

    public void markReleasedOnCancel(String orderId, long userId) {
        recordMapper.markReleased(orderId, userId);
    }

    private void pauseActivitySafely(long activityId) {
        try {
            reservations.pause(activityId);
        } catch (RuntimeException ignored) {
            log.warn("Unable to pause activity in Redis during missing reservation handling activityId={}", activityId);
        }
    }

    private void completeRedisSafely(long activityId, long userId, String requestKey, String orderId,
            long epoch, int slot, int version) {
        try {
            reservations.complete(activityId, userId, requestKey, orderId, epoch, slot, version);
        } catch (RuntimeException ignored) {
            log.debug("Redis completion skipped after durable order commit activityId={} orderId={}", activityId, orderId);
        }
    }

    private static boolean matchesIdentity(DurableRecord existing, SeckillOrderMessage message) {
        return existing.activityId() == message.getActivityId()
                && existing.userId() == message.getUserId()
                && existing.requestKey().equals(message.getRequestKey())
                && existing.admissionEpoch() == message.getAdmissionEpoch()
                && existing.allocationSlot() == message.getAllocationSlot()
                && existing.allocationVersion() == message.getAllocationVersion();
    }

    private void recordMetric(String outcome) {
        increment(metrics.get(outcome), 1);
    }

    private static void increment(Counter counter, int count) {
        if (counter != null) {
            try {
                counter.increment(count);
            } catch (RuntimeException ignored) {
            }
        }
    }
}
