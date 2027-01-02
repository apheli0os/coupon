package com.mall.seckill.service;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionFlow;
import com.mall.seckill.service.KafkaDurableMetrics.AdmissionStage;
import com.mall.seckill.service.KafkaDurableMetrics.StageOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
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
        private long highestOffset = -1;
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
            if (row.offset() <= highestOffset) {
                inconsistent = true;
                return;
            }
            highestOffset = row.offset();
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

    private record ActivityLaneKey(long activityId, int lane) { }

    private static final class PartitionLane {
        final int partition;
        final ReentrantLock access = new ReentrantLock(true);
        final Consumer<String, SeckillOrderMessage> consumer;
        final Map<ActivityLaneKey, ActivityLog> entries = new HashMap<>();
        boolean assigned;
        volatile long syncedOffset = -1L;

        PartitionLane(int partition, Consumer<String, SeckillOrderMessage> consumer) {
            this.partition = partition;
            this.consumer = consumer;
        }
    }

    private final String topic;
    private final Duration syncTimeout;
    private final Consumer<String, SeckillOrderMessage> consumer;
    private final boolean ownsConsumer;
    private final InternalServiceKey internalServiceKey;
    private final IntFunction<Consumer<String, SeckillOrderMessage>> partitionConsumerFactory;
    private final ReentrantLock access = new ReentrantLock(true);
    private final Object laneLifecycle = new Object();
    private final ConcurrentHashMap<Integer, PartitionLane> partitionLanes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicLong> maxSeqByActivity = new ConcurrentHashMap<>();
    private final Map<ActivityLaneKey, ActivityLog> entriesByActivity = new HashMap<>();
    private final Set<CommittedEntry> confirmedReleasedOrders = ConcurrentHashMap.newKeySet();
    private final Set<CommittedEntry> releaseChecks = ConcurrentHashMap.newKeySet();
    private final BitSet seenPartitions = new BitSet();
    private List<TopicPartition> assigned = List.of();
    private final LongSupplier syncClock;
    private final AtomicLong requested = new AtomicLong();
    private final Object readers = new Object();
    private ReadGroup queuedRead;
    private volatile boolean closed;
    private LaneTargets lastTargets;

    private record LaneTargets(long cutoff, Map<TopicPartition, Long> offsets) { }
    private volatile int activityPartitions = KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS;
    private volatile int topicPartitions;
    private volatile ReadSharing sharing;
    private volatile LaneSync laneSync;
    private volatile KafkaDurableMetrics durableMetrics;

    private record ReadSharing(boolean enabled, Counter syncs, Counter shared) { }

    private record LaneSync(boolean enabled, Counter skipped) { }

    @Autowired
    void configureReadSharing(@Value("${mall.seckill.kafka-durable.share-queued-reads:true}") boolean enabled,
                              MeterRegistry registry) {
        sharing = new ReadSharing(enabled, registry.counter("mall.seckill.kafka_durable.fence_syncs"),
                registry.counter("mall.seckill.kafka_durable.fence_shared_reads"));
    }

    @Autowired
    void configureLaneSync(@Value("${mall.seckill.kafka-durable.skip-caught-up-lane-sync:false}") boolean enabled,
                           MeterRegistry registry) {
        laneSync = new LaneSync(enabled, registry.counter("mall.seckill.kafka_durable.fence_lane_syncs_skipped"));
        Gauge.builder("mall.seckill.kafka_durable.skip_caught_up_lane_sync",
                        this, follower -> follower.skipCaughtUpLaneSync() ? 1 : 0)
                .register(registry);
    }

    private boolean skipCaughtUpLaneSync() {
        var policy = laneSync;
        return policy != null && policy.enabled();
    }

    private void recordSkippedLaneSync() {
        var policy = laneSync;
        if (policy != null) {
            policy.skipped().increment();
        }
    }

    @Autowired
    void configurePartitioning(
            @Value("${mall.seckill.kafka-durable.activity-partitions:1}") int activityPartitions,
            @Value("${mall.kafka.topic.partitions:8}") int topicPartitions) {
        KafkaDurablePartitioning.requireValidActivityPartitions(activityPartitions, topicPartitions);
        this.topicPartitions = topicPartitions;
        this.activityPartitions = activityPartitions;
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
        this(properties.topic(), properties.ackTimeout(), createConsumer(bootstrapServers), true, internalServiceKey,
                partition -> createConsumer(bootstrapServers));
    }

    public KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer) {
        this(topic, syncTimeout, consumer, ownsConsumer, null, null);
    }

    public KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer,
            InternalServiceKey internalServiceKey) {
        this(topic, syncTimeout, consumer, ownsConsumer, internalServiceKey, null);
    }

    KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer,
            InternalServiceKey internalServiceKey,
            IntFunction<Consumer<String, SeckillOrderMessage>> partitionConsumerFactory) {
        this(topic, syncTimeout, consumer, ownsConsumer, internalServiceKey, partitionConsumerFactory, System::nanoTime);
    }

    KafkaDurableFenceFollower(
            String topic,
            Duration syncTimeout,
            Consumer<String, SeckillOrderMessage> consumer,
            boolean ownsConsumer,
            InternalServiceKey internalServiceKey,
            IntFunction<Consumer<String, SeckillOrderMessage>> partitionConsumerFactory,
            LongSupplier syncClock) {
        this.syncClock = syncClock;
        this.topic = topic;
        this.syncTimeout = syncTimeout;
        this.consumer = consumer;
        this.ownsConsumer = ownsConsumer;
        this.internalServiceKey = internalServiceKey;
        this.partitionConsumerFactory = partitionConsumerFactory;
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
        if (usePartitionLanes()) {
            return syncActivityPartitionLanes(activityId);
        }
        var policy = sharing;
        long waitStart = System.nanoTime();
        long deadline = deadline();
        long lockWaitNanos = 0L;
        long workNanos = 0L;
        StageOutcome outcome = StageOutcome.ERROR;
        try {
            long result;
            var read = joinRead(policy, activityId);
            if (!read.leader()) {
                try {
                    awaitRead(read.group().done, deadline);
                    result = read.group().snapshot.get(activityId);
                } finally {
                    lockWaitNanos = System.nanoTime() - waitStart;
                }
                requireOpen();
                timeLeft(deadline);
                if (policy != null) {
                    policy.shared().increment();
                }
                outcome = StageOutcome.SHARED;
            } else {
                try {
                    access.lock();
                    try {
                        lockWaitNanos = System.nanoTime() - waitStart;
                        result = syncRead(read, activityId, deadline);
                        outcome = StageOutcome.SYNC;
                    } finally {
                        access.unlock();
                    }
                } finally {
                    workNanos = System.nanoTime() - waitStart - lockWaitNanos;
                    if (read.group() != null) {
                        if (outcome == StageOutcome.SYNC) {
                            read.group().done.complete(null);
                        } else {
                            read.group().done.completeExceptionally(new IllegalStateException("Kafka progress unavailable"));
                        }
                    }
                }
                if (policy != null) {
                    policy.syncs().increment();
                }
            }
            return result;
        } finally {
            KafkaDurableMetrics metrics = durableMetrics;
            if (metrics != null) {
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_LOCK_WAIT, outcome, lockWaitNanos);
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_SYNC, outcome, workNanos);
            }
        }
    }

    private static final class ReadGroup {
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private final Map<Long, Long> snapshot = new HashMap<>();
    }

    private record Read(boolean leader, ReadGroup group) { }

    private Read joinRead(ReadSharing policy, long activityId) {
        if (policy == null || !policy.enabled()) {
            return new Read(true, null);
        }
        synchronized (readers) {
            boolean leader = queuedRead == null;
            if (leader) {
                queuedRead = new ReadGroup();
            }
            queuedRead.snapshot.putIfAbsent(activityId, 0L);
            requested.incrementAndGet();
            return new Read(leader, queuedRead);
        }
    }

    private long syncRead(Read read, long activityId, long deadline) {
        if (read.group() != null) {
            synchronized (readers) {
                queuedRead = null;
            }
        }
        requireOpen();
        timeLeft(deadline);
        syncPartitions(null, -1L, deadline);
        if (read.group() == null) {
            return sequenceFor(activityId);
        }
        var snapshot = read.group().snapshot;
        snapshot.replaceAll((id, ignored) -> sequenceFor(id));
        return snapshot.get(activityId);
    }

    private long sequenceFor(long activityId) {
        AtomicLong observed = maxSeqByActivity.get(activityId);
        return observed == null ? 0L : observed.get();
    }

    private void awaitRead(CompletableFuture<Void> read, long deadline) {
        try {
            read.get(timeLeft(deadline), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted awaiting Kafka progress", interrupted);
        } catch (ExecutionException | TimeoutException unavailable) {
            throw new IllegalStateException("Cannot verify Kafka progress", unavailable);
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
        return evaluate(flow, new Candidate(activityId, orderId, userId, requestKey, epoch, slot, version),
                partition, offset, releasedChecker);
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
        return evaluate(flow, new Candidate(activityId, orderId, userId, requestKey, epoch, slot, version),
                null, -1L, releasedChecker);
    }

    private record Candidate(long activityId, String orderId, long userId, String requestKey, long epoch, int slot, int version) {
        boolean matches(CommittedEntry row) {
            return row != null && matchesIdentity(row, activityId, orderId, userId, requestKey, epoch, slot, version);
        }
    }

    private boolean usePartitionLanes() {
        return activityPartitions > 1 && partitionConsumerFactory != null;
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Kafka durable fence is closed");
        }
    }

    private PartitionLane laneForPartition(int partition) {
        requireOpen();
        var existing = partitionLanes.get(partition);
        if (existing != null) {
            return existing;
        }
        synchronized (laneLifecycle) {
            requireOpen();
            return partitionLanes.computeIfAbsent(partition, p -> new PartitionLane(p, partitionConsumerFactory.apply(p)));
        }
    }

    private long syncActivityPartitionLanes(long activityId) {
        long started = System.nanoTime();
        long deadline = deadline();
        var policy = sharing;
        long ticket = policy != null && policy.enabled() ? requested.incrementAndGet() : 0;
        var partitions = KafkaDurablePartitioning.activityPartitions(activityId, activityPartitions, topicPartitions)
                .stream().map(p -> new TopicPartition(topic, p)).toList();
        long waitNanos = 0;
        StageOutcome outcome = StageOutcome.ERROR;
        try {
            LaneTargets targets = null;
            boolean shared = false;
            if (ticket > 0) {
                long waiting = System.nanoTime();
                access.lock();
                try {
                    waitNanos += System.nanoTime() - waiting;
                    requireOpen();
                    timeLeft(deadline);
                    if (lastTargets != null && ticket <= lastTargets.cutoff()
                            && lastTargets.offsets().keySet().containsAll(partitions)) {
                        shared = true;
                    } else {
                        long cutoff = requested.get();
                        var ends = consumer.endOffsets(partitions, remaining(deadline));
                        timeLeft(deadline);
                        if (ends == null || ends.size() != partitions.size() || !ends.keySet().containsAll(partitions)
                                || ends.values().stream().anyMatch(value -> value == null || value < 0L)) {
                            throw new IllegalStateException("Incomplete Kafka durable partition snapshot");
                        }
                        lastTargets = new LaneTargets(cutoff, Map.copyOf(ends));
                    }
                    targets = lastTargets;
                } finally {
                    access.unlock();
                }
            }
            for (var partition : partitions) {
                long target = targets == null ? -1L : targets.offsets().get(partition);
                if (target == 0L) {
                    continue;
                }
                timeLeft(deadline);
                if (skipCaughtUpLaneSync() && target > 0L) {
                    PartitionLane existing = partitionLanes.get(partition.partition());
                    if (existing != null && existing.syncedOffset >= target) {
                        recordSkippedLaneSync();
                        continue;
                    }
                }
                PartitionLane lane = laneForPartition(partition.partition());
                long waiting = System.nanoTime();
                lane.access.lock();
                try {
                    waitNanos += System.nanoTime() - waiting;
                    syncSinglePartitionLane(lane, target, deadline);
                } finally {
                    lane.access.unlock();
                }
            }
            requireOpen();
            timeLeft(deadline);
            outcome = shared ? StageOutcome.SHARED : StageOutcome.SYNC;
            if (policy != null) {
                (shared ? policy.shared() : policy.syncs()).increment();
            }
            AtomicLong observed = maxSeqByActivity.get(activityId);
            return observed == null ? 0L : observed.get();
        } finally {
            var metrics = durableMetrics;
            if (metrics != null) {
                long workNanos = System.nanoTime() - started - waitNanos;
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_LOCK_WAIT, outcome, waitNanos);
                metrics.recordStageNanos(AdmissionFlow.PURCHASE, AdmissionStage.FENCE_PRE_SYNC, outcome, workNanos);
            }
        }
    }

    private ArbitrationResult evaluate(AdmissionFlow flow, Candidate candidate, Integer partition, long offset,
                                       Predicate<CommittedEntry> releasedChecker) {
        if (activityPartitions > 1) {
            int expectedPartition = KafkaDurablePartitioning.orderPartition(
                    candidate.activityId(), candidate.userId(), activityPartitions, topicPartitions);
            if (!KafkaDurablePartitioning.matchesOwnership(
                    candidate.activityId(), candidate.userId(), candidate.slot(), expectedPartition,
                    activityPartitions, topicPartitions)
                    || partition != null && partition != expectedPartition) {
                return ArbitrationResult.loser(candidate.orderId(), "PARTITION_OWNERSHIP_CONFLICT");
            }
            if (usePartitionLanes()) {
                return evaluatePartitionLane(flow, candidate, expectedPartition, partition != null, offset, releasedChecker);
            }
        }
        AdmissionFlow resolvedFlow = flow == null ? AdmissionFlow.PURCHASE : flow;
        long deadline = deadline();
        long waitStart = System.nanoTime();
        long lockWaitNanos = 0L;
        long syncNanos = -1L;
        long decideNanos = -1L;
        StageOutcome syncOutcome = StageOutcome.ERROR;
        StageOutcome decideOutcome = null;
        try {
            long decideStart;
            Decision decision;
            access.lock();
            try {
                long acquired = System.nanoTime();
                lockWaitNanos = acquired - waitStart;
                try {
                    syncPartitions(partition, offset + 1L, deadline);
                    syncOutcome = StageOutcome.OK;
                } catch (RuntimeException unavailable) {
                    log.warn("Kafka durable fence sync failed activityId={} orderId={}",
                            candidate.activityId(), candidate.orderId(), unavailable);
                    return ArbitrationResult.unknown(unavailable.getClass().getSimpleName());
                } finally {
                    syncNanos = System.nanoTime() - acquired;
                }
                decideStart = System.nanoTime();
                decision = prepareDecision(entriesByActivity, candidate, partition, offset);
            } finally {
                access.unlock();
            }
            ArbitrationResult result = resolveDecision(access, entriesByActivity, candidate, decision, releasedChecker);
            decideNanos = System.nanoTime() - decideStart;
            decideOutcome = arbitrationStageOutcome(result.outcome());
            return result;
        } finally {
            recordArbitrationMetrics(resolvedFlow, lockWaitNanos, syncOutcome, syncNanos, decideOutcome, decideNanos);
        }
    }

    private ArbitrationResult evaluatePartitionLane(AdmissionFlow flow, Candidate candidate, int targetPartition,
                                                    boolean requireCoord, long offset,
                                                    Predicate<CommittedEntry> releasedChecker) {
        AdmissionFlow resolvedFlow = flow == null ? AdmissionFlow.PURCHASE : flow;
        long deadline = deadline();
        PartitionLane lane = laneForPartition(targetPartition);
        long waitStart = System.nanoTime();
        long lockWaitNanos = 0L;
        long syncNanos = -1L;
        long decideNanos = -1L;
        StageOutcome syncOutcome = StageOutcome.ERROR;
        StageOutcome decideOutcome = null;
        try {
            long decideStart;
            Decision decision;
            lane.access.lock();
            try {
                long acquired = System.nanoTime();
                lockWaitNanos = acquired - waitStart;
                try {
                    syncSinglePartitionLane(lane, requireCoord ? offset + 1L : -1L, deadline);
                    syncOutcome = StageOutcome.OK;
                } catch (RuntimeException unavailable) {
                    log.warn("Kafka durable fence lane sync failed activityId={} orderId={} partition={}",
                            candidate.activityId(), candidate.orderId(), targetPartition, unavailable);
                    return ArbitrationResult.unknown(unavailable.getClass().getSimpleName());
                } finally {
                    syncNanos = System.nanoTime() - acquired;
                }
                decideStart = System.nanoTime();
                decision = prepareDecision(lane.entries, candidate, requireCoord ? targetPartition : null, offset);
            } finally {
                lane.access.unlock();
            }
            ArbitrationResult result = resolveDecision(lane.access, lane.entries, candidate, decision, releasedChecker);
            decideNanos = System.nanoTime() - decideStart;
            decideOutcome = arbitrationStageOutcome(result.outcome());
            return result;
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

    private record Decision(ArbitrationResult result, List<CommittedEntry> earlier, int slotCount, int buyerCount) {
        static Decision immediate(ArbitrationResult result) {
            return new Decision(result, List.of(), 0, 0);
        }
    }

    private ActivityLaneKey laneKey(long activityId, long userId) {
        int lane = activityPartitions > 1 ? KafkaDurablePartitioning.buyerLane(userId, activityPartitions) : 0;
        return new ActivityLaneKey(activityId, lane);
    }

    private Decision prepareDecision(Map<ActivityLaneKey, ActivityLog> logs, Candidate candidate, Integer partition, long offset) {
        ActivityLog ledger = logs.get(laneKey(candidate.activityId(), candidate.userId()));
        if (ledger == null) {
            return Decision.immediate(ArbitrationResult.notFound("EMPTY_LEDGER"));
        }
        if (ledger.inconsistent || partition != null && partition != ledger.partition) {
            return Decision.immediate(ArbitrationResult.unknown("ACTIVITY_PARTITION_CONFLICT"));
        }
        if (partition != null && !candidate.matches(ledger.offsets.get(offset))) {
            return Decision.immediate(ArbitrationResult.notFound("COORD_MISMATCH_OR_MISSING"));
        }
        CommittedEntry first = ledger.original.get(candidate.orderId());
        if (first != null && !candidate.matches(first)) {
            return Decision.immediate(ArbitrationResult.loser(first.orderId(), "ORDER_ID_IDENTITY_CONFLICT"));
        }
        ArbitrationResult result = first == null ? ArbitrationResult.notFound("ORDER_NOT_IN_KAFKA")
                : ArbitrationResult.winner(first.partition(), first.offset(), first.orderId());
        var slots = ledger.bySlot.getOrDefault(candidate.slot(), List.of());
        var buyers = ledger.byBuyer.getOrDefault(candidate.userId(), List.of());
        long before = first == null ? Long.MAX_VALUE : first.offset();
        if ((slots.isEmpty() || slots.get(0).offset() >= before) && (buyers.isEmpty() || buyers.get(0).offset() >= before)) {
            return Decision.immediate(result);
        }
        var earlier = new ArrayList<CommittedEntry>();
        for (var entry : slots) {
            if (entry.offset() < before) {
                earlier.add(entry);
            }
        }
        for (var entry : buyers) {
            if (entry.offset() < before && entry.slot() != candidate.slot()) {
                earlier.add(entry);
            }
        }
        return new Decision(result, List.copyOf(earlier), slots.size(), buyers.size());
    }

    private ArbitrationResult resolveDecision(ReentrantLock monitor, Map<ActivityLaneKey, ActivityLog> logs,
                                              Candidate candidate, Decision decision,
                                              Predicate<CommittedEntry> releasedChecker) {
        if (decision.earlier().isEmpty()) {
            return decision.result();
        }
        ArbitrationResult result = decision.result();
        for (var earlier : decision.earlier()) {
            var conflict = checkConflict(earlier, candidate, releasedChecker);
            if (conflict != null) {
                result = conflict;
                break;
            }
        }
        monitor.lock();
        try {
            ActivityLog ledger = logs.get(laneKey(candidate.activityId(), candidate.userId()));
            if (ledger.inconsistent) {
                return ArbitrationResult.unknown("ACTIVITY_PARTITION_CONFLICT");
            }
            if (decision.result().outcome() == ArbitrationOutcome.NOT_FOUND
                    && (ledger.original.containsKey(candidate.orderId())
                    || ledger.bySlot.getOrDefault(candidate.slot(), List.of()).size() != decision.slotCount()
                    || ledger.byBuyer.getOrDefault(candidate.userId(), List.of()).size() != decision.buyerCount())) {
                return ArbitrationResult.unknown("ACTIVITY_HISTORY_CHANGED");
            }
            return result;
        } finally {
            monitor.unlock();
        }
    }

    private ArbitrationResult checkConflict(CommittedEntry earlier, Candidate candidate, Predicate<CommittedEntry> releasedChecker) {
        if (earlier.epoch() == candidate.epoch() && earlier.slot() == candidate.slot() && earlier.version() == candidate.version()) {
            return ArbitrationResult.loser(earlier.orderId(), "SLOT_VERSION_CONFLICT");
        }
        if (earlier.userId() == candidate.userId() && earlier.requestKey().equals(candidate.requestKey())) {
            return ArbitrationResult.loser(earlier.orderId(), "REQUEST_KEY_CONFLICT");
        }
        if (confirmedReleasedOrders.contains(earlier)) {
            return null;
        }
        if (releasedChecker == null) {
            return ArbitrationResult.unknown("RELEASE_CHECKER_MISSING");
        }
        if (!releaseChecks.add(earlier)) {
            return ArbitrationResult.unknown("RELEASE_CHECK_IN_PROGRESS");
        }
        try {
            if (confirmedReleasedOrders.contains(earlier) || releasedChecker.test(earlier)) {
                confirmedReleasedOrders.add(earlier);
                return null;
            }
        } catch (RuntimeException unavailable) {
            return ArbitrationResult.unknown("RELEASE_CHECK_UNAVAILABLE");
        } finally {
            releaseChecks.remove(earlier);
        }
        return ArbitrationResult.loser(earlier.orderId(),
                earlier.slot() == candidate.slot() ? "ACTIVE_SLOT_CONFLICT" : "ACTIVE_BUYER_CONFLICT");
    }

    private void syncPartitions(Integer requiredPartition, long requiredNextOffset, long deadline) {
        requireOpen();
        ensureAssigned(deadline);
        if (requiredPartition != null && requiredNextOffset > 0L) {
            if (requiredPartition < 0 || requiredPartition >= assigned.size()) {
                throw new IllegalStateException("Kafka durable partition not assigned: " + requiredPartition);
            }
            consumeThrough(consumer, entriesByActivity, assigned.get(requiredPartition), requiredNextOffset, deadline);
            return;
        }
        var targets = consumer.endOffsets(assigned, remaining(deadline));
        if (targets == null || targets.size() != assigned.size()) {
            throw new IllegalStateException("Incomplete Kafka durable end offsets");
        }
        for (var tp : assigned) {
            Long target = targets.get(tp);
            if (target == null || target < 0L) {
                throw new IllegalStateException("Missing Kafka durable offset for " + tp);
            }
        }
        while (!caughtUp(targets, deadline)) {
            pollRecords(consumer, entriesByActivity, deadline);
        }
        timeLeft(deadline);
    }

    private void syncSinglePartitionLane(PartitionLane lane, long requiredNextOffset, long deadline) {
        requireOpen();
        timeLeft(deadline);
        if (skipCaughtUpLaneSync() && requiredNextOffset > 0L && lane.assigned && lane.syncedOffset >= requiredNextOffset) {
            recordSkippedLaneSync();
            return;
        }
        TopicPartition tp = new TopicPartition(topic, lane.partition);
        if (!lane.assigned) {
            lane.consumer.assign(List.of(tp));
            lane.consumer.seekToBeginning(List.of(tp));
            lane.assigned = true;
        }
        long target = requiredNextOffset;
        if (target <= 0L) {
            var ends = lane.consumer.endOffsets(List.of(tp), remaining(deadline));
            if (ends == null || ends.size() != 1 || ends.get(tp) == null || ends.get(tp) < 0L) {
                throw new IllegalStateException("Incomplete Kafka durable lane end offsets for " + tp);
            }
            target = ends.get(tp);
            if (skipCaughtUpLaneSync() && target > 0L && lane.syncedOffset >= target) {
                recordSkippedLaneSync();
                return;
            }
        }
        long position = consumeThrough(lane.consumer, lane.entries, tp, target, deadline);
        if (position > lane.syncedOffset) {
            lane.syncedOffset = position;
        }
    }

    private long consumeThrough(Consumer<String, SeckillOrderMessage> reader, Map<ActivityLaneKey, ActivityLog> logs,
                                TopicPartition partition, long target, long deadline) {
        long position = -1L;
        while (target > 0) {
            position = reader.position(partition, remaining(deadline));
            if (position >= target) {
                break;
            }
            pollRecords(reader, logs, deadline);
        }
        timeLeft(deadline);
        return position;
    }

    private void pollRecords(Consumer<String, SeckillOrderMessage> reader,
                             Map<ActivityLaneKey, ActivityLog> logs, long deadline) {
        var budget = Duration.ofNanos(Math.min(timeLeft(deadline), 100_000_000L));
        for (var record : reader.poll(budget)) {
            ingestRecord(logs, record);
        }
    }

    private void ingestRecord(Map<ActivityLaneKey, ActivityLog> logs, ConsumerRecord<String, SeckillOrderMessage> record) {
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
        if (hasIdentity && activityPartitions > 1
                && !KafkaDurablePartitioning.matchesOwnership(
                msg.getActivityId(), msg.getUserId(), msg.getAllocationSlot(), record.partition(),
                activityPartitions, topicPartitions)) {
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
            ActivityLaneKey key = laneKey(msg.getActivityId(), msg.getUserId());
            logs.computeIfAbsent(key, ignored -> new ActivityLog(record.partition())).append(entry);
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

    private void ensureAssigned(long deadline) {
        var infos = consumer.partitionsFor(topic, remaining(deadline));
        timeLeft(deadline);
        if (infos == null || infos.isEmpty() || infos.size() < assigned.size()
                || topicPartitions > 0 && infos.size() != topicPartitions) {
            throw new IllegalStateException("Incomplete Kafka durable partition metadata");
        }
        seenPartitions.clear();
        for (PartitionInfo info : infos) {
            if (info == null || !topic.equals(info.topic()) || info.partition() < 0 || info.partition() >= infos.size()
                    || seenPartitions.get(info.partition())) {
                throw new IllegalStateException("Invalid Kafka durable partition metadata");
            }
            seenPartitions.set(info.partition());
        }
        if (assigned.size() == infos.size()) {
            return;
        }
        var latest = new ArrayList<TopicPartition>(infos.size());
        latest.addAll(assigned);
        for (int index = assigned.size(); index < infos.size(); index++) {
            latest.add(new TopicPartition(topic, index));
        }
        consumer.assign(latest);
        consumer.seekToBeginning(latest.subList(assigned.size(), latest.size()));
        assigned = List.copyOf(latest);
    }

    private boolean caughtUp(Map<TopicPartition, Long> targets, long deadline) {
        for (var entry : targets.entrySet()) {
            long target = entry.getValue();
            if (target > 0 && consumer.position(entry.getKey(), remaining(deadline)) < target) {
                return false;
            }
        }
        return true;
    }

    private long deadline() {
        return syncClock.getAsLong() + syncTimeout.toNanos();
    }

    private long timeLeft(long deadline) {
        long left = deadline - syncClock.getAsLong();
        if (left <= 0) {
            throw new IllegalStateException("Timed out synchronizing Kafka durable fence for topic " + topic);
        }
        return left;
    }

    private Duration remaining(long deadline) {
        return Duration.ofNanos(timeLeft(deadline));
    }

    @PreDestroy
    public void close() {
        access.lock();
        try {
            closeConsumers();
        } finally {
            access.unlock();
        }
    }

    private void closeConsumers() {
        List<PartitionLane> lanes;
        synchronized (laneLifecycle) {
            if (closed) {
                return;
            }
            closed = true;
            lanes = List.copyOf(partitionLanes.values());
            partitionLanes.clear();
            lastTargets = null;
        }
        if (ownsConsumer) {
            try {
                consumer.close(Duration.ofSeconds(1));
            } catch (RuntimeException ignored) {
                log.debug("Ignoring Kafka durable fence consumer close failure");
            }
            for (PartitionLane lane : lanes) {
                lane.access.lock();
                try {
                    try {
                        lane.consumer.close(Duration.ofSeconds(1));
                    } catch (RuntimeException ignored) {
                        log.debug("Ignoring Kafka durable fence lane close failure");
                    }
                } finally {
                    lane.access.unlock();
                }
            }
        }
    }
}
