package com.mall.gateway.filter;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.KafkaFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    record Sample(int healthySamples, long lag, long measuredAt, Map<Integer, Long> partitionLag) {
        boolean admitting(long now, long staleAfter) {
            return healthySamples == HEALTHY_SAMPLES_TO_OPEN && now - measuredAt <= staleAfter;
        }

        Sample unavailable() {
            return new Sample(0, lag, measuredAt, partitionLag);
        }
    }

    private final Admin admin;
    private final String topic;
    private final String group;
    private final Duration maxAge;
    private final long staleAfterNanos;
    private final MeterRegistry metrics;
    private final Counter failedSamples;
    private final Set<Integer> observedPartitions = new HashSet<>();
    private volatile Sample sample;
    private final AtomicBoolean legacyPending = new AtomicBoolean();
    private volatile long legacyLag = -1;

    KafkaBacklogGuard(
            @Value("${mall.gateway.adaptive.kafka.bootstrap-servers}") String bootstrap,
            @Value("${mall.gateway.adaptive.kafka.topic}") String topic,
            @Value("${mall.gateway.adaptive.kafka.group}") String group,
            @Value("${mall.gateway.adaptive.kafka.max-age}") Duration maxAge,
            @Value("${mall.gateway.adaptive.kafka.stale-after}") Duration staleAfter,
            MeterRegistry metrics) {
        this.topic = topic;
        this.metrics = metrics;
        this.failedSamples = metrics.counter("mall.gateway.adaptive.kafka.sample.errors");
        this.group = group;
        this.maxAge = maxAge;
        this.staleAfterNanos = staleAfter.toNanos();
        this.admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "2000",
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "1500"));
        Gauge.builder("mall.gateway.adaptive.kafka.lag", this, KafkaBacklogGuard::lag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.kafka.admitting", this, guard -> guard.admitting() ? 1 : 0)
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

    boolean admitting() {
        Sample last = sample;
        return last != null && last.admitting(System.nanoTime(), staleAfterNanos);
    }

    private long lag() {
        Sample last = sample;
        return last == null ? -1L : last.lag();
    }

    @Scheduled(fixedDelayString = "${mall.gateway.adaptive.kafka.poll-ms}")
    void refresh() {
        try {
            long started = System.nanoTime();
            long cutoff = System.currentTimeMillis() - maxAge.toMillis();
            var description = admin.describeTopics(List.of(topic)).topicNameValues().get(topic);
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata();
            List<TopicPartition> partitions = description.get().partitions().stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            var ends = offsets(partitions, OffsetSpec.latest());
            var starts = offsets(partitions, OffsetSpec.earliest());
            var threshold = offsets(partitions, OffsetSpec.forTimestamp(cutoff));
            var commits = committed.get();
            var latest = ends.get();
            var earliest = starts.get();
            var freshOffsets = threshold.get();

            long lag = 0;
            Map<Integer, Long> partitionLag = new HashMap<>();
            boolean overdue = false;
            for (TopicPartition partition : partitions) {
                OffsetAndMetadata commit = commits.get(partition);
                long first = earliest.get(partition).offset();
                long next = commit == null ? first : Math.max(first, commit.offset());
                long end = latest.get(partition).offset();
                long fresh = freshOffsets.get(partition).offset();
                long remaining = Math.max(0, end - next);
                partitionLag.put(partition.partition(), remaining);
                lag += remaining;
                overdue |= isOverdue(next, end, fresh);
            }
            int healthy = nextHealthySamples(sample, overdue || partitions.isEmpty(), started, staleAfterNanos);
            sample = new Sample(healthy, lag, started, Map.copyOf(partitionLag));
            for (int partition : partitionLag.keySet()) {
                if (observedPartitions.add(partition)) {
                    Gauge.builder("mall.gateway.adaptive.kafka.partition.lag", this,
                                    guard -> guard.sample.partitionLag().getOrDefault(partition, 0L))
                            .tag("partition", Integer.toString(partition)).register(metrics);
                }
            }
        } catch (InterruptedException e) {
            invalidateSample();
            Thread.currentThread().interrupt();
        } catch (ExecutionException | RuntimeException e) {
            invalidateSample();
            LOG.debug("Could not refresh admission backlog sample for {}", topic, e);
        }
    }

    private void invalidateSample() {
        failedSamples.increment();
        Sample previous = sample;
        if (previous != null) {
            sample = previous.unavailable();
        }
    }

    static boolean isOverdue(long next, long end, long firstFresh) {
        return next < end && (firstFresh < 0 || next < firstFresh);
    }

    static int nextHealthySamples(Sample previous, boolean overdue, long started, long staleAfter) {
        if (overdue) {
            return 0;
        }
        if (previous == null || started - previous.measuredAt() > staleAfter) {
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

    @PreDestroy
    void close() {
        admin.close(Duration.ofSeconds(1));
    }
}
