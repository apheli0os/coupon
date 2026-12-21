package com.mall.seckill.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionStage;
import com.mall.seckill.service.KafkaDurableMetrics.StageOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

@Slf4j
@Component
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableFenceFollower {

    private static final int MAX_REASONABLE_STOCK = 10_000_000;

    public record CommittedEntry(
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            long seq,
            int partition,
            long offset) {
    }

    private static final class ActivityLog {
        private final int partition;
        private final Map<Long, CommittedEntry> offsets = new HashMap<>();
        private final Map<String, CommittedEntry> original = new HashMap<>();
        private final Map<Integer, List<CommittedEntry>> bySlot = new HashMap<>();
        private final Map<Long, List<CommittedEntry>> byBuyer = new HashMap<>();
        private boolean inconsistent;

        ActivityLog(int partition) {
            this.partition = partition;
        }

        void append(CommittedEntry row) {
            if (row.partition() != partition) {
                inconsistent = true;
                return;
            }
            CommittedEntry existing = offsets.putIfAbsent(row.offset(), row);
            if (existing != null) {
                inconsistent |= !existing.equals(row);
                return;
            }
            CommittedEntry first = original.putIfAbsent(row.orderId(), row);
            if (first != null && matchesIdentity(first, row.activityId(), row.orderId(), row.userId(),
                    row.requestKey(), row.epoch(), row.slot(), row.version())) {
                return;
            }
            bySlot.computeIfAbsent(row.slot(), ignored -> new ArrayList<>()).add(row);
            byBuyer.computeIfAbsent(row.userId(), ignored -> new ArrayList<>()).add(row);
        }
    }

    public enum ArbitrationOutcome {
        WINNER,
        CONFLICT_LOSER,
        NOT_FOUND,
        UNKNOWN
    }

    public record ArbitrationResult(
            ArbitrationOutcome outcome,
            int canonicalPartition,
            long canonicalOffset,
            String winningOrderId,
            String reason) {

        public static ArbitrationResult winner(int partition, long offset, String orderId) {
            return new ArbitrationResult(ArbitrationOutcome.WINNER, partition, offset, orderId, "OK");
        }

        public static ArbitrationResult loser(String winningOrderId, String reason) {
            return new ArbitrationResult(ArbitrationOutcome.CONFLICT_LOSER, -1, -1L, winningOrderId, reason);
        }

        public static ArbitrationResult notFound(String reason) {
            return new ArbitrationResult(ArbitrationOutcome.NOT_FOUND, -1, -1L, null, reason);
        }

        public static ArbitrationResult unknown(String reason) {
            return new ArbitrationResult(ArbitrationOutcome.UNKNOWN, -1, -1L, null, reason);
        }
    }

    public interface FenceArbiter {
        long syncAndGetMaxSeq(long activityId);

        ArbitrationResult arbitrate(
                long activityId,
                String orderId,
                long userId,
                String requestKey,
                long epoch,
                int slot,
                int version,
                int partition,
                long offset,
                Predicate<CommittedEntry> releasedChecker);

        ArbitrationResult inspectExisting(
                long activityId,
                String orderId,
                long userId,
                String requestKey,
                long epoch,
                int slot,
                int version,
                Predicate<CommittedEntry> releasedChecker);
    }

    public interface FlowAwareFenceArbiter extends FenceArbiter {
        ArbitrationResult arbitrate(
                AdmissionFlow flow,
                long activityId,
                String orderId,
                long userId,
                String requestKey,
                long epoch,
                int slot,
                int version,
                int partition,
                long offset,
                Predicate<CommittedEntry> releasedChecker);

        ArbitrationResult inspectExisting(
                AdmissionFlow flow,
                long activityId,
                String orderId,
                long userId,
                String requestKey,
                long epoch,
                int slot,
                int version,
                Predicate<CommittedEntry> releasedChecker);
    }

    @FunctionalInterface
    public interface FenceReader {
        long syncAndGetMaxSeq(long activityId);
    }

    private final String topic;
    private final Duration syncTimeout;
    private final Consumer<String, SeckillOrderMessage> consumer;
    private final boolean ownsConsumer;
    private final InternalServiceKey internalServiceKey;
    private final ConcurrentHashMap<Long, AtomicLong> maxSeqByActivity = new ConcurrentHashMap<>();
    private final Map<Long, ActivityLog> entriesByActivity = new HashMap<>();
    private final Set<String> confirmedReleasedOrders = new HashSet<>();
    private final Set<TopicPartition> assigned = new HashSet<>();
    private final AtomicLong requested = new AtomicLong();
    private long syncedThrough;
    private volatile ReadSharing sharing;
    private volatile KafkaDurableMetrics durableMetrics;

    private record ReadSharing(boolean enabled, Counter syncs, Counter shared) { }

    @Autowired
    void configureReadSharing(@Value("${mall.seckill.kafka-durable.share-queued-reads:false}") boolean enabled,
                              MeterRegistry registry) {
        sharing = new ReadSharing(enabled, registry.counter("mall.seckill.kafka_durable.fence_syncs"),
                registry.counter("mall.seckill.kafka_durable.fence_shared_reads"));
    }

    @Autowired(required = false)
    void configureMetrics(KafkaDurableMetrics durableMetrics) {
        this.durableMetrics = durableMetrics;
    }

    @Autowired
    public KafkaDurableFenceFollower(
            KafkaDurableProperties properties,
            InternalServiceKey internalServiceKey,
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        this(properties.topic(), properties.ackTimeout(), createConsumer(bootstrapServers), true, internalServiceKey);
    }

    public KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer) {
        this(topic, syncTimeout, consumer, ownsConsumer, null);
    }

    public KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer,
            InternalServiceKey internalServiceKey) {
        this.topic = topic;
        this.syncTimeout = syncTimeout;
        this.consumer = consumer;
        this.ownsConsumer = ownsConsumer;
        this.internalServiceKey = internalServiceKey;
    }

    private static Consumer<String, SeckillOrderMessage> createConsumer(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 5);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2500);
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        JsonDeserializer<SeckillOrderMessage> valueDeserializer = new JsonDeserializer<>(SeckillOrderMessage.class, false);
        valueDeserializer.addTrustedPackages("com.mall.common.message");
        return new KafkaConsumer<>(props, new StringDeserializer(), valueDeserializer);
    }

    public FenceArbiter asArbiter() {
        return new FlowAwareFenceArbiter() {
            @Override
            public long syncAndGetMaxSeq(long activityId) {
                return KafkaDurableFenceFollower.this.syncAndGetMaxSeq(activityId);
            }

            @Override
            public ArbitrationResult arbitrate(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                return KafkaDurableFenceFollower.this.arbitrate(
                        AdmissionFlow.PURCHASE, activityId, orderId, userId, requestKey, epoch, slot, version, partition, offset, releasedChecker);
            }

            @Override
            public ArbitrationResult arbitrate(
                    AdmissionFlow flow, long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version, int partition, long offset,
                    Predicate<CommittedEntry> releasedChecker) {
                return KafkaDurableFenceFollower.this.arbitrate(
                        flow, activityId, orderId, userId, requestKey, epoch, slot, version, partition, offset, releasedChecker);
            }

            @Override
            public ArbitrationResult inspectExisting(
                    long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return KafkaDurableFenceFollower.this.inspectExisting(
                        AdmissionFlow.PURCHASE, activityId, orderId, userId, requestKey, epoch, slot, version, releasedChecker);
            }

            @Override
            public ArbitrationResult inspectExisting(
                    AdmissionFlow flow, long activityId, String orderId, long userId, String requestKey,
                    long epoch, int slot, int version,
                    Predicate<CommittedEntry> releasedChecker) {
                return KafkaDurableFenceFollower.this.inspectExisting(
                        flow, activityId, orderId, userId, requestKey, epoch, slot, version, releasedChecker);
            }
        };
    }

    public long syncAndGetMaxSeq(long activityId) {
        var policy = sharing;
        long ticket = policy != null && policy.enabled() ? requested.incrementAndGet() : 0;
        long waitStart = System.nanoTime();
        long lockWaitNanos = 0L;
        long workNanos = 0L;
        StageOutcome outcome = StageOutcome.ERROR;
        try {
            synchronized (this) {
                long acquired = System.nanoTime();
                lockWaitNanos = acquired - waitStart;
                try {
                    if (ticket == 0 || ticket > syncedThrough) {
                        long cutoff = requested.get();
                        syncPartitions(null, -1L);
                        syncedThrough = cutoff;
                        if (policy != null) {
                            policy.syncs().increment();
                        }
                        outcome = StageOutcome.SYNC;
                    } else {
                        policy.shared().increment();
                        outcome = StageOutcome.SHARED;
                    }
                    AtomicLong observed = maxSeqByActivity.get(activityId);
                    return observed == null ? 0L : observed.get();
                } finally {
                    workNanos = System.nanoTime() - acquired;
                }
            }
        } finally {
            KafkaDurableMetrics metrics = durableMetrics;
            if (metrics != null) {
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_LOCK_WAIT, outcome, lockWaitNanos);
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_SYNC, outcome, workNanos);
            }
        }
    }

    public ArbitrationResult arbitrate(
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            int partition,
            long offset,
            Predicate<CommittedEntry> releasedChecker) {
        return arbitrate(AdmissionFlow.PURCHASE, activityId, orderId, userId, requestKey, epoch, slot, version, partition, offset, releasedChecker);
    }

    public ArbitrationResult arbitrate(
            AdmissionFlow flow,
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            int partition,
            long offset,
            Predicate<CommittedEntry> releasedChecker) {
        if (partition < 0 || offset < 0L || orderId == null || orderId.isBlank()
                || requestKey == null || requestKey.isBlank() || epoch < 1L || slot < 1 || version < 1) {
            return ArbitrationResult.notFound("INVALID_CANDIDATE_ARGS");
        }
        AdmissionFlow resolvedFlow = flow == null ? AdmissionFlow.PURCHASE : flow;
        long waitStart = System.nanoTime();
        long lockWaitNanos = 0L;
        long syncNanos = -1L;
        long decideNanos = -1L;
        StageOutcome syncOutcome = StageOutcome.ERROR;
        StageOutcome decideOutcome = null;
        try {
            synchronized (this) {
                long acquired = System.nanoTime();
                lockWaitNanos = acquired - waitStart;
                long syncStart = acquired;
                try {
                    syncPartitions(partition, offset + 1L);
                    syncNanos = System.nanoTime() - syncStart;
                    syncOutcome = StageOutcome.OK;
                } catch (RuntimeException unavailable) {
                    syncNanos = System.nanoTime() - syncStart;
                    log.warn("Kafka durable fence arbitration sync failed activityId={} orderId={}", activityId, orderId, unavailable);
                    return ArbitrationResult.unknown(unavailable.getClass().getSimpleName());
                }
                long decideStart = System.nanoTime();
                ArbitrationResult result;
                ActivityLog ledger = entriesByActivity.get(activityId);
                if (ledger == null) {
                    result = ArbitrationResult.notFound("EMPTY_LEDGER");
                } else if (ledger.inconsistent || partition != ledger.partition) {
                    result = ArbitrationResult.unknown("ACTIVITY_PARTITION_CONFLICT");
                } else {
                    CommittedEntry atTarget = ledger.offsets.get(offset);
                    if (atTarget == null || !matchesIdentity(atTarget, activityId, orderId, userId, requestKey, epoch, slot, version)) {
                        result = ArbitrationResult.notFound("COORD_MISMATCH_OR_MISSING");
                    } else {
                        result = decide(ledger, activityId, orderId, userId, requestKey, epoch, slot, version, releasedChecker);
                    }
                }
                decideNanos = System.nanoTime() - decideStart;
                decideOutcome = arbitrationStageOutcome(result.outcome());
                return result;
            }
        } finally {
            recordArbitrationMetrics(resolvedFlow, lockWaitNanos, syncOutcome, syncNanos, decideOutcome, decideNanos);
        }
    }

    public ArbitrationResult inspectExisting(
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            Predicate<CommittedEntry> releasedChecker) {
        return inspectExisting(AdmissionFlow.PURCHASE, activityId, orderId, userId, requestKey, epoch, slot, version, releasedChecker);
    }

    public ArbitrationResult inspectExisting(
            AdmissionFlow flow,
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            Predicate<CommittedEntry> releasedChecker) {
        if (orderId == null || orderId.isBlank() || requestKey == null || requestKey.isBlank()
                || epoch < 1L || slot < 1 || version < 1) {
            return ArbitrationResult.notFound("INVALID_CANDIDATE_ARGS");
        }
        AdmissionFlow resolvedFlow = flow == null ? AdmissionFlow.PURCHASE : flow;
        long waitStart = System.nanoTime();
        long lockWaitNanos = 0L;
        long syncNanos = -1L;
        long decideNanos = -1L;
        StageOutcome syncOutcome = StageOutcome.ERROR;
        StageOutcome decideOutcome = null;
        try {
            synchronized (this) {
                long acquired = System.nanoTime();
                lockWaitNanos = acquired - waitStart;
                long syncStart = acquired;
                try {
                    syncPartitions(null, -1L);
                    syncNanos = System.nanoTime() - syncStart;
                    syncOutcome = StageOutcome.OK;
                } catch (RuntimeException unavailable) {
                    syncNanos = System.nanoTime() - syncStart;
                    log.warn("Kafka durable fence inspect sync failed activityId={} orderId={}", activityId, orderId, unavailable);
                    return ArbitrationResult.unknown(unavailable.getClass().getSimpleName());
                }
                long decideStart = System.nanoTime();
                ArbitrationResult result;
                ActivityLog ledger = entriesByActivity.get(activityId);
                if (ledger == null) {
                    result = ArbitrationResult.notFound("EMPTY_LEDGER");
                } else {
                    result = decide(ledger, activityId, orderId, userId, requestKey, epoch, slot, version, releasedChecker);
                }
                decideNanos = System.nanoTime() - decideStart;
                decideOutcome = arbitrationStageOutcome(result.outcome());
                return result;
            }
        } finally {
            recordArbitrationMetrics(resolvedFlow, lockWaitNanos, syncOutcome, syncNanos, decideOutcome, decideNanos);
        }
    }

    private void recordArbitrationMetrics(
            AdmissionFlow flow,
            long lockWaitNanos,
            StageOutcome syncOutcome,
            long syncNanos,
            StageOutcome decideOutcome,
            long decideNanos) {
        KafkaDurableMetrics metrics = durableMetrics;
        if (metrics == null) {
            return;
        }
        metrics.recordStageNanos(flow, AdmissionStage.FENCE_ARBITRATE_LOCK_WAIT, syncOutcome, lockWaitNanos);
        if (syncNanos >= 0L) {
            metrics.recordStageNanos(flow, AdmissionStage.FENCE_ARBITRATE_SYNC, syncOutcome, syncNanos);
        }
        if (decideOutcome != null && decideNanos >= 0L) {
            metrics.recordStageNanos(flow, AdmissionStage.FENCE_ARBITRATE_DECIDE, decideOutcome, decideNanos);
        }
    }

    private static StageOutcome arbitrationStageOutcome(ArbitrationOutcome outcome) {
        if (outcome == ArbitrationOutcome.WINNER) {
            return StageOutcome.OK;
        }
        if (outcome == ArbitrationOutcome.NOT_FOUND) {
            return StageOutcome.NOT_FOUND;
        }
        if (outcome == ArbitrationOutcome.CONFLICT_LOSER) {
            return StageOutcome.CONFLICT;
        }
        return StageOutcome.ERROR;
    }

    private ArbitrationResult decide(ActivityLog ledger, long activityId, String orderId, long userId,
            String requestKey, long epoch, int slot, int version, Predicate<CommittedEntry> releasedChecker) {
        if (ledger.inconsistent) {
            return ArbitrationResult.unknown("ACTIVITY_PARTITION_CONFLICT");
        }
        CommittedEntry first = ledger.original.get(orderId);
        if (first != null && !matchesIdentity(first, activityId, orderId, userId, requestKey, epoch, slot, version)) {
            return ArbitrationResult.loser(first.orderId(), "ORDER_ID_IDENTITY_CONFLICT");
        }
        long before = first == null ? Long.MAX_VALUE : first.offset();
        for (CommittedEntry entry : ledger.bySlot.getOrDefault(slot, List.of())) {
            if (entry.offset() < before) {
                ArbitrationResult conflict = checkConflict(entry, userId, requestKey, epoch, slot, version, releasedChecker);
                if (conflict != null) {
                    return conflict;
                }
            }
        }
        for (CommittedEntry entry : ledger.byBuyer.getOrDefault(userId, List.of())) {
            if (entry.offset() < before && entry.slot() != slot) {
                ArbitrationResult conflict = checkConflict(entry, userId, requestKey, epoch, slot, version, releasedChecker);
                if (conflict != null) {
                    return conflict;
                }
            }
        }
        return first == null ? ArbitrationResult.notFound("ORDER_NOT_IN_KAFKA")
                : ArbitrationResult.winner(first.partition(), first.offset(), orderId);
    }

    private ArbitrationResult checkConflict(
            CommittedEntry earlier,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version,
            Predicate<CommittedEntry> releasedChecker) {
        if (earlier.epoch() == epoch && earlier.slot() == slot && earlier.version() == version) {
            return ArbitrationResult.loser(earlier.orderId(), "SLOT_VERSION_CONFLICT");
        }
        if (earlier.userId() == userId && earlier.requestKey().equals(requestKey)) {
            return ArbitrationResult.loser(earlier.orderId(), "REQUEST_KEY_CONFLICT");
        }
        if (earlier.slot() == slot || earlier.userId() == userId) {
            if (confirmedReleasedOrders.contains(earlier.orderId())) {
                return null;
            }
            if (releasedChecker == null) {
                return ArbitrationResult.unknown("RELEASE_CHECKER_MISSING");
            }
            boolean released;
            try {
                released = releasedChecker.test(earlier);
            } catch (RuntimeException unavailable) {
                return ArbitrationResult.unknown("RELEASE_CHECK_UNAVAILABLE");
            }
            if (released) {
                confirmedReleasedOrders.add(earlier.orderId());
                return null;
            }
            return ArbitrationResult.loser(earlier.orderId(),
                    earlier.slot() == slot ? "ACTIVE_SLOT_CONFLICT" : "ACTIVE_BUYER_CONFLICT");
        }
        return null;
    }

    private void syncPartitions(Integer requiredPartition, long requiredNextOffset) {
        long deadlineNanos = System.nanoTime() + syncTimeout.toNanos();
        ensureAssigned();
        if (assigned.isEmpty()) {
            throw new IllegalStateException("Kafka durable topic has no assigned partitions: " + topic);
        }
        Map<TopicPartition, Long> targets;
        if (requiredPartition != null && requiredNextOffset > 0L) {
            TopicPartition tp = new TopicPartition(topic, requiredPartition);
            if (!assigned.contains(tp)) {
                throw new IllegalStateException("Kafka durable partition not assigned: " + tp);
            }
            targets = Map.of(tp, requiredNextOffset);
        } else {
            targets = consumer.endOffsets(assigned, remaining(deadlineNanos));
            if (targets == null || !targets.keySet().equals(assigned)
                    || targets.values().stream().anyMatch(value -> value == null || value < 0L)) {
                throw new IllegalStateException("Incomplete Kafka durable end offsets");
            }
        }
        while (!caughtUp(targets)) {
            Duration left = remaining(deadlineNanos);
            if (left.isZero() || left.isNegative()) {
                throw new IllegalStateException("Timed out synchronizing Kafka durable fence for topic " + topic);
            }
            Duration pollBudget = left.compareTo(Duration.ofMillis(100)) > 0 ? Duration.ofMillis(100) : left;
            ConsumerRecords<String, SeckillOrderMessage> records = consumer.poll(pollBudget);
            for (ConsumerRecord<String, SeckillOrderMessage> record : records) {
                ingestRecord(record);
            }
        }
    }

    private void ingestRecord(ConsumerRecord<String, SeckillOrderMessage> record) {
        SeckillOrderMessage msg = record.value();
        if (msg == null || msg.getActivityId() == null) {
            return;
        }
        boolean hasIdentity = msg.getOrderId() != null && !msg.getOrderId().isBlank()
                && msg.getUserId() != null
                && msg.getRequestKey() != null && !msg.getRequestKey().isBlank()
                && msg.getAdmissionEpoch() != null && msg.getAdmissionEpoch() >= 1L
                && msg.getAllocationSlot() != null && msg.getAllocationSlot() >= 1
                && msg.getAllocationVersion() != null && msg.getAllocationVersion() >= 1;
        if (internalServiceKey != null && (!hasIdentity
                || !KafkaDurableCredential.verify(internalServiceKey.value(), msg, MAX_REASONABLE_STOCK))) {
            return;
        }
        if (msg.getAllocationSeq() != null && msg.getAllocationSeq() > 0L) {
            maxSeqByActivity
                    .computeIfAbsent(msg.getActivityId(), key -> new AtomicLong(0L))
                    .accumulateAndGet(msg.getAllocationSeq(), Math::max);
        }
        if (hasIdentity) {
            long seq = msg.getAllocationSeq() == null || msg.getAllocationSeq() < 1L ? 1L : msg.getAllocationSeq();
            CommittedEntry entry = new CommittedEntry(
                    msg.getActivityId(),
                    msg.getOrderId(),
                    msg.getUserId(),
                    msg.getRequestKey(),
                    msg.getAdmissionEpoch(),
                    msg.getAllocationSlot(),
                    msg.getAllocationVersion(),
                    seq,
                    record.partition(),
                    record.offset());
            entriesByActivity.computeIfAbsent(msg.getActivityId(), key -> new ActivityLog(record.partition())).append(entry);
        }
    }

    private static boolean matchesIdentity(
            CommittedEntry entry,
            long activityId,
            String orderId,
            long userId,
            String requestKey,
            long epoch,
            int slot,
            int version) {
        return entry.activityId() == activityId
                && entry.orderId().equals(orderId)
                && entry.userId() == userId
                && entry.requestKey().equals(requestKey)
                && entry.epoch() == epoch
                && entry.slot() == slot
                && entry.version() == version;
    }

    private void ensureAssigned() {
        List<PartitionInfo> infos = consumer.partitionsFor(topic, syncTimeout);
        if (infos == null || infos.isEmpty()) {
            throw new IllegalStateException("Missing Kafka durable partition metadata");
        }
        Set<TopicPartition> latest = new HashSet<>(infos.size());
        for (PartitionInfo info : infos) {
            latest.add(new TopicPartition(topic, info.partition()));
        }
        if (!latest.equals(assigned)) {
            List<TopicPartition> added = new ArrayList<>();
            for (TopicPartition tp : latest) {
                if (!assigned.contains(tp)) {
                    added.add(tp);
                }
            }
            consumer.assign(latest);
            if (!added.isEmpty()) {
                consumer.seekToBeginning(added);
            }
            assigned.clear();
            assigned.addAll(latest);
        }
    }

    private boolean caughtUp(Map<TopicPartition, Long> targets) {
        for (Map.Entry<TopicPartition, Long> entry : targets.entrySet()) {
            long target = entry.getValue() == null ? 0L : entry.getValue();
            if (target > 0L && consumer.position(entry.getKey()) < target) {
                return false;
            }
        }
        return true;
    }

    private static Duration remaining(long deadlineNanos) {
        long leftNanos = deadlineNanos - System.nanoTime();
        return leftNanos <= 0L ? Duration.ZERO : Duration.ofNanos(leftNanos);
    }

    @PreDestroy
    public synchronized void close() {
        if (ownsConsumer) {
            try {
                consumer.close(Duration.ofSeconds(1));
            } catch (RuntimeException ignored) {
                log.debug("Ignoring Kafka durable fence consumer close failure");
            }
        }
    }
}
