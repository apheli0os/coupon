package com.mall.gateway.filter;

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.KafkaFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(name = "mall.gateway.adaptive.kafka.enabled", havingValue = "true")
final class KafkaBacklogGuard {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaBacklogGuard.class);

    private static final int HEALTHY_SAMPLES_TO_OPEN = 3;
    private static final String LEGACY_TOPIC = "seckill-topic";
    private static final String LEGACY_GROUP = "order-seckill-consumer-group";

    record Sample(int healthySamples, long lag, long measuredAt, Map<Integer, Long> partitionLag, String reason,
                  BacklogAdmission.State candidate) {
        Sample(int healthySamples, long lag, long measuredAt, Map<Integer, Long> partitionLag, String reason) {
            this(healthySamples, lag, measuredAt, partitionLag, reason, BacklogAdmission.State.COLD);
        }

        boolean admitting(long now, long staleAfter) {
            return healthySamples == HEALTHY_SAMPLES_TO_OPEN && isFresh(measuredAt, now, staleAfter);
        }

        Sample unavailable() {
            return new Sample(0, -1, measuredAt, Map.of(), "unavailable");
        }
    }

    private final Admin admin;
    private final Admin salesAdmin;
    private final Clock clock;
    private final String topic;
    private final String group;
    private final Duration maxAge;
    private final BacklogAdmission.Mode policy;
    private final BacklogAdmission.SalesPolicy salesPolicy;
    private final BacklogAdmission admission;
    private final long hardAgeMillis;
    private final Counter probeAllowed;
    private final Counter probeRejected;
    private final long staleAfterNanos;
    private final MeterRegistry metrics;
    private final Counter failedSamples;
    private final Map<String, Counter> blocked = new HashMap<>();
    private final KafkaDeliveryMonitor delivery;
    private final Set<Integer> observedPartitions = new HashSet<>();
    private volatile Sample sample;
    private final AtomicBoolean legacyPending = new AtomicBoolean();
    private volatile long legacyLag = -1;

    KafkaBacklogGuard(String bootstrap, String topic, String group, Duration maxAge,
                      Duration staleAfter, String mode, boolean peerEnabled, MeterRegistry metrics) {
        this(bootstrap, topic, group, maxAge, staleAfter, mode, peerEnabled, metrics,
                "strict", Duration.ofSeconds(3), 50, "enforce");
    }

    KafkaBacklogGuard(String bootstrap, String topic, String group, Duration maxAge,
                      Duration staleAfter, String mode, boolean peerEnabled, MeterRegistry metrics,
                      String configuredPolicy, Duration hardAge, int limitedQps) {
        this(bootstrap, topic, group, maxAge, staleAfter, mode, peerEnabled, metrics,
                configuredPolicy, hardAge, limitedQps, "enforce");
    }

    KafkaBacklogGuard(String bootstrap, String topic, String group, Duration maxAge,
                      Duration staleAfter, String mode, boolean peerEnabled, MeterRegistry metrics,
                      String configuredPolicy, Duration hardAge, int limitedQps, String configuredSalesPolicy) {
        this(bootstrap, topic, group, maxAge, staleAfter, mode, peerEnabled, metrics,
                configuredPolicy, hardAge, limitedQps, configuredSalesPolicy, false);
    }

    @Autowired
    KafkaBacklogGuard(
            @Value("${mall.gateway.adaptive.kafka.bootstrap-servers}") String bootstrap,
            @Value("${mall.gateway.adaptive.kafka.topic}") String topic,
            @Value("${mall.gateway.adaptive.kafka.group}") String group,
            @Value("${mall.gateway.adaptive.kafka.max-age}") Duration maxAge,
            @Value("${mall.gateway.adaptive.kafka.stale-after}") Duration staleAfter,
            @Value("${mall.seckill.admission.mode:${SECKILL_ADMISSION_MODE:redis-sharded}}") String mode,
            @Value("${mall.gateway.adaptive.kafka.peer-enabled:false}") boolean peerEnabled,
            MeterRegistry metrics,
            @Value("${mall.gateway.adaptive.kafka.policy:progressive}") String configuredPolicy,
            @Value("${mall.gateway.adaptive.kafka.hard-age:3s}") Duration hardAge,
            @Value("${mall.gateway.adaptive.kafka.limited-qps:50}") int limitedQps,
            @Value("${mall.gateway.adaptive.kafka.sales-policy:enforce}") String configuredSalesPolicy,
            @Value("${mall.gateway.adaptive.kafka.skip-caught-up-offsets:false}") boolean skipCaughtUpOffsets) {
        policy = BacklogAdmission.Mode.parse(configuredPolicy);
        salesPolicy = BacklogAdmission.SalesPolicy.parse(configuredSalesPolicy);
        hardAgeMillis = hardAge.toMillis();
        if (maxAge.toMillis() <= 0 || staleAfter.toMillis() <= 0
                || policy != BacklogAdmission.Mode.STRICT && hardAgeMillis <= maxAge.toMillis()) {
            throw new IllegalArgumentException("Invalid gateway backlog age thresholds");
        }
        admission = new BacklogAdmission(limitedQps);
        String normalizedMode = mode.replace('_', '-');
        boolean durable = "sql-durable".equalsIgnoreCase(normalizedMode);
        boolean kafkaDurable = "redis-kafka-durable".equalsIgnoreCase(normalizedMode);
        String defaultTopic = durable ? "seckill-admission-v2"
                : (kafkaDurable ? "seckill-kafka-durable-v1" : LEGACY_TOPIC);
        String defaultGroup = durable ? "order-admission-v2-group"
                : (kafkaDurable ? "order-kafka-durable-v1-group" : LEGACY_GROUP);
        this.topic = topic.isBlank() ? defaultTopic : topic.trim();
        this.metrics = metrics;
        this.clock = metrics.config().clock();
        this.failedSamples = metrics.counter("mall.gateway.adaptive.kafka.sample.errors");
        this.group = group.isBlank() ? defaultGroup : group.trim();
        if (kafkaDurable && (!"seckill-kafka-durable-v1".equals(this.topic)
                || !"order-kafka-durable-v1-group".equals(this.group))) {
            throw new IllegalArgumentException(
                    "redis-kafka-durable mode requires matching topic seckill-kafka-durable-v1 and group order-kafka-durable-v1-group");
        }
        Gauge.builder("mall.gateway.adaptive.kafka.source", this, guard -> 1)
                .tag("topic", this.topic).tag("group", this.group).register(metrics);
        boolean sqlTopic = "seckill-admission-v2".equals(this.topic);
        if (peerEnabled && (!durable || !sqlTopic || !"order-admission-v2-group".equals(this.group))) {
            throw new IllegalArgumentException("Delivery peers require the durable order topic and group");
        }
        this.maxAge = maxAge;
        this.staleAfterNanos = staleAfter.toNanos();
        this.admin = Admin.create(adminConfig(bootstrap));
        Admin secondary = this.admin;
        if (salesPolicy == BacklogAdmission.SalesPolicy.OBSERVE) {
            try {
                secondary = Admin.create(adminConfig(bootstrap));
            } catch (RuntimeException failure) {
                this.admin.close(Duration.ofSeconds(1));
                throw failure;
            }
        }
        this.salesAdmin = secondary;
        boolean durableCreation = sqlTopic || durable && !LEGACY_TOPIC.equals(this.topic);
        String created = durableCreation ? "seckill-created-v2" : "seckill-order-created-topic";
        delivery = new KafkaDeliveryMonitor(admin, salesAdmin, this.topic, this.group, created, peerEnabled, metrics,
                salesPolicy, skipCaughtUpOffsets);
        String policyName = policy.name().toLowerCase(java.util.Locale.ROOT);
        Gauge.builder("mall.gateway.adaptive.kafka.policy", this, guard -> 1)
                .tag("mode", policyName).register(metrics);
        String salesPolicyName = salesPolicy.name().toLowerCase(java.util.Locale.ROOT);
        Gauge.builder("mall.gateway.adaptive.kafka.sales.policy", this, guard -> 1)
                .tag("mode", salesPolicyName).register(metrics);
        Gauge.builder("mall.gateway.adaptive.kafka.candidate.qps", this, KafkaBacklogGuard::candidateLimit)
                .register(metrics);
        probeAllowed = metrics.counter("mall.gateway.adaptive.kafka.probes", "decision", "allow", "mode", policyName);
        probeRejected = metrics.counter("mall.gateway.adaptive.kafka.probes", "decision", "reject", "mode", policyName);
        Gauge.builder("mall.gateway.adaptive.kafka.sample.age.ms", this, guard -> guard.ageMillis()).register(metrics);
        Gauge.builder("mall.gateway.adaptive.kafka.lag", this, KafkaBacklogGuard::lag).register(metrics);
        for (String reason : List.of("order_overdue", "sales_overdue", "order_uncovered", "sales_uncovered",
                "unavailable", "stale", "recovering")) {
            blocked.put(reason, metrics.counter("mall.gateway.adaptive.kafka.blocked", "reason", reason));
        }
        Gauge.builder("mall.gateway.adaptive.kafka.admitting", this, guard -> guard.canAdmit() ? 1 : 0)
                .register(metrics);
        Gauge.builder("mall.gateway.kafka.legacy.lag", this, guard -> guard.legacyLag)
                .tag("topic", LEGACY_TOPIC).tag("group", LEGACY_GROUP).register(metrics);
    }

    @Scheduled(fixedDelayString = "${mall.gateway.adaptive.kafka.legacy-poll-ms:5000}")
    void refreshLegacyLag() {
        if (!legacyPending.compareAndSet(false, true)) {
            return;
        }
        String source = LEGACY_TOPIC;
        try {
            var description = admin.describeTopics(List.of(source)).topicNameValues().get(source).toCompletionStage();
            var commits = admin.listConsumerGroupOffsets(LEGACY_GROUP).partitionsToOffsetAndMetadata().toCompletionStage();
            description.thenCompose(info -> {
                var partitions = info.partitions().stream().map(p -> new TopicPartition(source, p.partition())).toList();
                var ends = offsets(partitions, OffsetSpec.latest()).toCompletionStage();
                var starts = offsets(partitions, OffsetSpec.earliest()).toCompletionStage();
                return ends.thenCombine(starts, (last, first) -> commits.thenApply(offsets -> partitions.stream().mapToLong(p -> {
                    var commit = offsets.get(p);
                    long earliest = first.get(p).offset();
                    long next = commit == null ? earliest : Math.max(earliest, commit.offset());
                    return Math.max(0, last.get(p).offset() - next);
                }).sum())).thenCompose(stage -> stage);
            }).whenComplete((lag, error) -> {
                legacyLag = error == null ? lag : -1;
                legacyPending.set(false);
            });
        } catch (RuntimeException unavailable) {
            legacyLag = -1;
            legacyPending.set(false);
        }
    }

    private boolean canAdmit() {
        Sample last = sample;
        return last != null && last.admitting(clock.monotonicTime(), staleAfterNanos);
    }

    private double candidateLimit() {
        Sample last = sample;
        long now = clock.monotonicTime();
        if (last == null || !isFresh(last.measuredAt(), now, staleAfterNanos)) {
            return 0;
        }
        return last.admitting(now, staleAfterNanos) ? -1 : admission.limit(last.candidate().step());
    }

    boolean admitting() {
        Sample last = sample;
        long now = clock.monotonicTime();
        if (last != null && last.admitting(now, staleAfterNanos)) {
            return true;
        }
        boolean fresh = last != null && isFresh(last.measuredAt(), now, staleAfterNanos);
        String reason = last == null ? "unavailable" : fresh ? last.reason() : "stale";
        if (fresh && admission.limit(last.candidate().step()) > 0) {
            boolean allowed = admission.tryPermit(last.candidate().step(), now);
            Sample current = sample;
            long checked = clock.monotonicTime();
            if (last != current || !isFresh(last.measuredAt(), checked, staleAfterNanos)) {
                if (current != null && current.admitting(checked, staleAfterNanos)) {
                    return true;
                }
                String currentReason = current == null ? "unavailable"
                        : isFresh(current.measuredAt(), checked, staleAfterNanos) ? current.reason() : "stale";
                blocked.get(currentReason).increment();
                return false;
            }
            if (allowed) {
                probeAllowed.increment();
                if (policy == BacklogAdmission.Mode.PROGRESSIVE) {
                    return true;
                }
            } else {
                probeRejected.increment();
            }
        }
        blocked.get(reason).increment();
        return false;
    }

    private double ageMillis() {
        Sample last = sample;
        return last == null ? -1 : (clock.monotonicTime() - last.measuredAt()) / 1_000_000.0;
    }

    private long lag() {
        Sample last = sample;
        return last == null ? -1L : last.lag();
    }

    @Scheduled(fixedDelayString = "${mall.gateway.adaptive.kafka.poll-ms}")
    void refresh() {
        long now = clock.wallTime();
        long cutoff = now - maxAge.toMillis();
        try {
            long started = clock.monotonicTime();
            Long hardCutoff = policy == BacklogAdmission.Mode.STRICT ? null : now - hardAgeMillis;
            var snapshot = delivery.read(cutoff, hardCutoff, staleAfterNanos);
            Sample previous = sample;
            long completed = clock.monotonicTime();
            if (!isFresh(started, completed, staleAfterNanos)) {
                delivery.invalidate();
                failedSamples.increment();
                sample = new Sample(0, -1, started, Map.of(), "stale");
                delivery.observeSales(cutoff, staleAfterNanos);
                return;
            }
            boolean enforceSales = salesPolicy == BacklogAdmission.SalesPolicy.ENFORCE;
            boolean unhealthy = !snapshot.ready() || snapshot.hardStop() || !snapshot.covered()
                    || snapshot.lag() < 0 || enforceSales && snapshot.salesLag() < 0;
            int healthy = nextHealthySamples(previous, unhealthy, completed, staleAfterNanos);
            var state = previous != null && isFresh(previous.measuredAt(), completed, staleAfterNanos)
                    ? previous.candidate() : BacklogAdmission.State.COLD;
            var candidate = policy == BacklogAdmission.Mode.STRICT
                    ? BacklogAdmission.State.COLD : state.next(snapshot, healthy, salesPolicy);
            sample = new Sample(healthy, snapshot.lag(), started, snapshot.partitionLag(), snapshot.reason(), candidate);
            for (int partition : snapshot.partitionLag().keySet()) {
                if (observedPartitions.add(partition)) {
                    Gauge.builder("mall.gateway.adaptive.kafka.partition.lag", this,
                                    guard -> guard.sample.partitionLag().getOrDefault(partition, -1L))
                            .tag("partition", Integer.toString(partition)).register(metrics);
                }
            }
            delivery.observeSales(cutoff, staleAfterNanos);
        } catch (InterruptedException e) {
            invalidateSample();
            Thread.currentThread().interrupt();
        } catch (ExecutionException | java.util.concurrent.TimeoutException | RuntimeException e) {
            invalidateSample();
            LOG.debug("Could not refresh admission backlog sample for {}", topic, e);
            delivery.observeSales(cutoff, staleAfterNanos);
        }
    }

    private static Map<String, Object> adminConfig(String bootstrap) {
        return Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "2000",
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "1500");
    }

    private void invalidateSample() {
        delivery.invalidate();
        failedSamples.increment();
        Sample previous = sample;
        if (previous != null) {
            sample = previous.unavailable();
        }
    }

    static boolean isOverdue(long next, long end, long firstFresh) {
        return next < end && (firstFresh < 0 || next < firstFresh);
    }

    static boolean isFresh(long measuredAt, long now, long staleAfter) {
        return now >= measuredAt && now - measuredAt <= staleAfter;
    }

    static int nextHealthySamples(Sample previous, boolean overdue, long completed, long staleAfter) {
        if (overdue) {
            return 0;
        }
        if (previous == null || !isFresh(previous.measuredAt(), completed, staleAfter)) {
            return 1;
        }
        return Math.min(HEALTHY_SAMPLES_TO_OPEN, previous.healthySamples() + 1);
    }

    private KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> offsets(
            List<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(partition -> request.put(partition, spec));
        return admin.listOffsets(request).all();
    }

    boolean salesIdle() {
        return delivery.salesIdle();
    }

    @PreDestroy
    void close() {
        try {
            delivery.close();
        } finally {
            try {
                admin.close(Duration.ofSeconds(1));
            } finally {
                if (salesAdmin != admin) {
                    salesAdmin.close(Duration.ofSeconds(1));
                }
            }
        }
    }
}
