package com.mall.seckill.service;

import com.mall.common.constants.CommonConstant;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.seckill.config.KafkaDurableProperties;
import com.mall.seckill.config.SeckillAdmissionProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

@Slf4j
@Component
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableProtectionGuard {

    public record Snapshot(
            boolean healthy,
            int minReplicas,
            int minIsr,
            int configuredMinIsr,
            boolean uncleanElectionDisabled,
            long checkedAtNanos,
            String reason) {

        static Snapshot unavailable(String reason, long nowNanos) {
            return new Snapshot(false, 0, 0, 0, false, nowNanos, reason);
        }
    }

    @FunctionalInterface
    public interface TopicInspector {
        Snapshot inspect(String topic, KafkaDurableProperties properties, long nowNanos) throws Exception;
    }

    private final SeckillAdmissionProperties admissionMode;
    private final KafkaDurableProperties properties;
    private final TopicInspector inspector;
    private final LongSupplier nanoClock;
    private final Admin ownedAdmin;
    @Value("${mall.kafka.topic.partitions:8}")
    private int expectedPartitions = 8;
    @Value("${mall.seckill.kafka-durable.activity-partitions:1}")
    private volatile int activityPartitions = KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS;
    private volatile Snapshot last = Snapshot.unavailable("UNINITIALIZED", 0L);

    @Autowired
    public KafkaDurableProtectionGuard(
            SeckillAdmissionProperties admissionMode,
            KafkaDurableProperties properties,
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            MeterRegistry metrics) {
        this.admissionMode = Objects.requireNonNull(admissionMode);
        this.properties = Objects.requireNonNull(properties);
        this.nanoClock = System::nanoTime;
        this.ownedAdmin = admissionMode.redisKafkaDurable()
                ? Admin.create(Map.of(
                        AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "2000",
                        AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "2500"))
                : null;
        this.inspector = this::inspectWithAdmin;
        registerMetrics(metrics);
    }

    KafkaDurableProtectionGuard(
            SeckillAdmissionProperties admissionMode,
            KafkaDurableProperties properties,
            TopicInspector inspector,
            LongSupplier nanoClock,
            MeterRegistry metrics) {
        this.admissionMode = Objects.requireNonNull(admissionMode);
        this.properties = Objects.requireNonNull(properties);
        this.inspector = Objects.requireNonNull(inspector);
        this.nanoClock = Objects.requireNonNull(nanoClock);
        this.ownedAdmin = null;
        registerMetrics(metrics);
    }

    private void registerMetrics(MeterRegistry metrics) {
        Gauge.builder("mall.seckill.kafka_durable.activity_partitions", this,
                guard -> guard.activityPartitions).register(metrics);
        Gauge.builder("mall.seckill.kafka_durable.topic_partitions", this,
                guard -> guard.expectedPartitions).register(metrics);
        Gauge.builder("mall.seckill.kafka_durable.protection.healthy", this,
                guard -> guard.isProtected() ? 1 : 0).register(metrics);
        Gauge.builder("mall.seckill.kafka_durable.protection.min_isr", this,
                guard -> guard.last.minIsr()).register(metrics);
        Gauge.builder("mall.seckill.kafka_durable.protection.min_rf", this,
                guard -> guard.last.minReplicas()).register(metrics);
    }

    @PostConstruct
    public void verifyOnStartup() {
        if (admissionMode.redisKafkaDurable()) {
            refresh();
        }
    }

    @Scheduled(fixedDelayString = "${mall.seckill.kafka-durable.protection-poll-ms:2000}")
    public void scheduledRefresh() {
        if (admissionMode.redisKafkaDurable()) {
            refresh();
        }
    }

    public synchronized Snapshot refresh() {
        long now = nanoClock.getAsLong();
        if (!KafkaDurablePartitioning.isValidActivityPartitions(activityPartitions, expectedPartitions)) {
            last = Snapshot.unavailable("INVALID_ACTIVITY_PARTITIONS", now);
            return last;
        }
        try {
            int minRf = Integer.MAX_VALUE;
            int minIsr = Integer.MAX_VALUE;
            int minConfiguredIsr = Integer.MAX_VALUE;
            for (String topic : List.of(properties.topic(), properties.topic() + ".DLQ",
                    properties.cancelTopic(), properties.cancelTopic() + ".DLQ")) {
                Snapshot result = inspector.inspect(topic, properties, now);
                if (result == null || !result.healthy()) {
                    last = result == null ? Snapshot.unavailable(topic + ":NULL_SNAPSHOT", now)
                            : new Snapshot(false, result.minReplicas(), result.minIsr(), result.configuredMinIsr(),
                                    result.uncleanElectionDisabled(), now, topic + ":" + result.reason());
                    return last;
                }
                minRf = Math.min(minRf, result.minReplicas());
                minIsr = Math.min(minIsr, result.minIsr());
                minConfiguredIsr = Math.min(minConfiguredIsr, result.configuredMinIsr());
            }
            last = new Snapshot(true, minRf, minIsr, minConfiguredIsr, true, now, "OK");
        } catch (Exception failure) {
            last = Snapshot.unavailable(failure.getClass().getSimpleName(), now);
            log.warn("Kafka durable topic protection check failed topic={}", properties.topic(), failure);
        }
        return last;
    }

    void configureActivityPartitions(int partitions) {
        KafkaDurablePartitioning.requireValidActivityPartitions(partitions, expectedPartitions);
        activityPartitions = partitions;
    }

    public int activityPartitions() {
        return activityPartitions;
    }

    public int expectedPartitions() {
        return expectedPartitions;
    }

    int orderPartition(long activityId) {
        return KafkaDurablePartitioning.basePartition(activityId, expectedPartitions);
    }

    int orderPartition(long activityId, long userId) {
        return KafkaDurablePartitioning.orderPartition(activityId, userId, activityPartitions, expectedPartitions);
    }

    public boolean isProtected() {
        if (!CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER.equals(properties.topic())) {
            return false;
        }
        Snapshot current = last;
        if (!current.healthy()) {
            return false;
        }
        long ageNanos = nanoClock.getAsLong() - current.checkedAtNanos();
        return ageNanos >= 0L && ageNanos <= properties.protectionStaleAfter().toNanos();
    }

    public Snapshot currentSnapshot() {
        return last;
    }

    private Snapshot inspectWithAdmin(String topic, KafkaDurableProperties cfg, long nowNanos) throws Exception {
        if (ownedAdmin == null) {
            return Snapshot.unavailable("ADMIN_DISABLED", nowNanos);
        }
        TopicDescription description = ownedAdmin.describeTopics(List.of(topic))
                .topicNameValues().get(topic).get(2500, TimeUnit.MILLISECONDS);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Config config = ownedAdmin.describeConfigs(List.of(resource))
                .values().get(resource).get(2500, TimeUnit.MILLISECONDS);
        return evaluateMetadata(description.partitions(), config, cfg, expectedPartitions, nowNanos);
    }

    public static Snapshot evaluateMetadata(
            List<TopicPartitionInfo> partitions,
            Config config,
            KafkaDurableProperties cfg,
            int expectedPartitions,
            long nowNanos) {
        if (partitions == null || partitions.isEmpty()) {
            return Snapshot.unavailable("NO_PARTITIONS", nowNanos);
        }
        if (partitions.size() != expectedPartitions) {
            return Snapshot.unavailable("PARTITION_COUNT_MISMATCH", nowNanos);
        }
        int minRf = Integer.MAX_VALUE;
        int minIsr = Integer.MAX_VALUE;
        for (TopicPartitionInfo partition : partitions) {
            if (partition == null || partition.leader() == null || partition.leader().id() < 0) {
                return Snapshot.unavailable("LEADER_UNKNOWN", nowNanos);
            }
            int rf = partition.replicas() == null ? 0 : partition.replicas().size();
            int isr = partition.isr() == null ? 0 : partition.isr().size();
            minRf = Math.min(minRf, rf);
            minIsr = Math.min(minIsr, isr);
        }
        int configuredMinIsr = parseIntConfig(config, "min.insync.replicas", 1);
        ConfigEntry unclean = config == null ? null : config.get("unclean.leader.election.enable");
        if (unclean == null || !("false".equalsIgnoreCase(unclean.value()) || "true".equalsIgnoreCase(unclean.value()))) {
            return Snapshot.unavailable("UNCLEAN_LEADER_ELECTION_UNKNOWN", nowNanos);
        }
        boolean uncleanDisabled = "false".equalsIgnoreCase(unclean.value());
        int requiredRf = Math.max(KafkaDurableProperties.REQUIRED_MIN_REPLICATION_FACTOR, cfg.minReplicationFactor());
        int requiredIsr = Math.max(KafkaDurableProperties.REQUIRED_MIN_IN_SYNC_REPLICAS, cfg.minInSyncReplicas());
        boolean rfOk = minRf >= requiredRf;
        boolean isrOk = minIsr >= Math.max(requiredIsr, configuredMinIsr);
        boolean minIsrConfigOk = configuredMinIsr >= requiredIsr;
        boolean healthy = rfOk && isrOk && minIsrConfigOk && uncleanDisabled;
        String reason = healthy ? "OK" : buildReason(rfOk, isrOk, minIsrConfigOk, uncleanDisabled);
        return new Snapshot(healthy, minRf, minIsr, configuredMinIsr, uncleanDisabled, nowNanos, reason);
    }

    private static String buildReason(boolean rfOk, boolean isrOk, boolean minIsrConfigOk, boolean uncleanDisabled) {
        if (!rfOk) {
            return "RF_BELOW_MIN";
        }
        if (!isrOk) {
            return "ISR_BELOW_MIN";
        }
        if (!minIsrConfigOk) {
            return "MIN_ISR_CONFIG_BELOW_MIN";
        }
        if (!uncleanDisabled) {
            return "UNCLEAN_LEADER_ELECTION_ENABLED";
        }
        return "UNKNOWN";
    }

    private static int parseIntConfig(Config config, String name, int fallback) {
        if (config == null) {
            return fallback;
        }
        ConfigEntry entry = config.get(name);
        if (entry == null || entry.value() == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(entry.value().trim());
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    @PreDestroy
    void close() {
        if (ownedAdmin != null) {
            ownedAdmin.close(Duration.ofSeconds(1));
        }
    }
}
