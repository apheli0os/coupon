package com.mall.gateway.filter;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class KafkaDeliveryMonitor {
    private static final String SALES = "seckill-sold-counter-group";

    record Snapshot(boolean ready, long lag, Map<Integer, Long> partitionLag, String reason,
                    boolean covered, boolean hardStop, long salesLag) { }

    private record Lane(String stage, String group, String topic) { }

    private record Tail(Map<TopicPartition, ListOffsetsResultInfo> first, Map<TopicPartition, ListOffsetsResultInfo> end,
                        Map<TopicPartition, ListOffsetsResultInfo> fresh) { }

    private record Progress(boolean covered, boolean ready, long lag, Map<Integer, Long> partitions) {
        static final Progress UNAVAILABLE = new Progress(false, false, -1, Map.of());

        String reason(String stage) {
            if (lag < 0) {
                return "unavailable";
            }
            return stage + (covered ? "_overdue" : "_uncovered");
        }
    }

    private final Admin admin;
    private final String topic;
    private final String created;
    private final List<Lane> lanes;
    private final MeterRegistry metrics;
    private volatile Map<Lane, Progress> observations = Map.of();

    KafkaDeliveryMonitor(Admin admin, String topic, String group, String created, boolean peer, MeterRegistry metrics) {
        this.admin = admin;
        this.topic = topic;
        this.created = created;
        this.metrics = metrics;
        List<Lane> configured = new ArrayList<>();
        configured.add(new Lane("order", group, topic));
        configured.add(new Lane("sales", SALES, created));
        if (peer) {
            configured.add(new Lane("order", group + "-peer", topic));
            configured.add(new Lane("sales", SALES + "-peer", created));
        }
        this.lanes = List.copyOf(configured);
        lanes.forEach(this::register);
    }

    private void register(Lane lane) {
        Gauge.builder("mall.gateway.delivery.covered", this,
                        monitor -> monitor.progress(lane).covered() ? 1 : 0)
                .tag("stage", lane.stage()).tag("group", lane.group()).register(metrics);
        Gauge.builder("mall.gateway.delivery.ready", this,
                        monitor -> monitor.progress(lane).ready() ? 1 : 0)
                .tag("stage", lane.stage()).tag("group", lane.group()).register(metrics);
        Gauge.builder("mall.gateway.delivery.lag", this, monitor -> monitor.progress(lane).lag())
                .tag("stage", lane.stage()).tag("group", lane.group()).register(metrics);
    }

    private Progress progress(Lane lane) {
        return observations.getOrDefault(lane, Progress.UNAVAILABLE);
    }

    void invalidate() {
        observations = Map.of();
    }

    static <T> T await(KafkaFuture<T> request, long deadline) throws ExecutionException, InterruptedException, TimeoutException {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new TimeoutException("Kafka delivery sample deadline");
        }
        return request.get(left, TimeUnit.NANOSECONDS);
    }

    Snapshot read(long cutoff, Long hardCutoff, long budgetNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + Math.min(budgetNanos, TimeUnit.SECONDS.toNanos(2));
        var descriptions = admin.describeTopics(List.of(topic, created)).topicNameValues();
        var assignments = admin.describeConsumerGroups(lanes.stream().map(Lane::group).toList()).describedGroups();
        var commits = new HashMap<Lane, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>>();
        for (Lane lane : lanes) {
            commits.put(lane, admin.listConsumerGroupOffsets(lane.group()).partitionsToOffsetAndMetadata());
        }
        var required = Map.of(topic, partitions(await(descriptions.get(topic), deadline)),
                created, partitions(await(descriptions.get(created), deadline)));
        var all = new HashSet<>(required.get(topic));
        all.addAll(required.get(created));
        if (all.isEmpty()) {
            invalidate();
            return new Snapshot(false, -1, Map.of(), "unavailable", false, true, -1);
        }
        var membership = new HashMap<Lane, ConsumerGroupDescription>();
        var positions = new HashMap<Lane, Map<TopicPartition, OffsetAndMetadata>>();
        for (Lane lane : lanes) {
            try {
                membership.put(lane, await(assignments.get(lane.group()), deadline));
                positions.put(lane, await(commits.get(lane), deadline));
            } catch (ExecutionException failure) {
                metrics.counter("mall.gateway.delivery.sample.errors", "stage", lane.stage(), "group", lane.group()).increment();
            }
        }
        var starts = offsets(all, OffsetSpec.earliest());
        var ends = offsets(all, OffsetSpec.latest());
        var threshold = offsets(all, OffsetSpec.forTimestamp(cutoff));
        var tail = new Tail(await(starts, deadline), await(ends, deadline), await(threshold, deadline));
        var current = new HashMap<Lane, Progress>();
        positions.forEach((lane, offsets) -> current.put(lane,
                inspect(required.get(lane.topic()), membership.get(lane), offsets, tail)));
        observations = Map.copyOf(current);
        var orders = best("order");
        var sales = best("sales");
        String reason = !orders.ready() ? orders.reason("order")
                : !sales.ready() ? sales.reason("sales") : "recovering";
        boolean ready = orders.ready() && sales.ready();
        boolean covered = orders.covered() && sales.covered();
        boolean hardStop = !ready;
        if (!ready && covered && hardCutoff != null) {
            var hard = new Tail(tail.first(), tail.end(), await(offsets(all, OffsetSpec.forTimestamp(hardCutoff)), deadline));
            hardStop = !withinLimit("order", required, membership, positions, hard)
                    || !withinLimit("sales", required, membership, positions, hard);
        }
        return new Snapshot(ready, orders.lag(), orders.partitions(), reason, covered, hardStop, sales.lag());
    }

    private boolean withinLimit(String stage, Map<String, Set<TopicPartition>> required,
                                Map<Lane, ConsumerGroupDescription> membership,
                                Map<Lane, Map<TopicPartition, OffsetAndMetadata>> positions, Tail hard) {
        return positions.entrySet().stream().anyMatch(entry -> {
            Lane lane = entry.getKey();
            return stage.equals(lane.stage()) && inspect(required.get(lane.topic()), membership.get(lane), entry.getValue(), hard).ready();
        });
    }

    private Progress best(String stage) {
        return lanes.stream().filter(lane -> stage.equals(lane.stage())).map(this::progress)
                .filter(progress -> progress.lag() >= 0)
                .min(Comparator.comparing(Progress::ready).thenComparing(Progress::covered).reversed()
                        .thenComparingLong(Progress::lag))
                .orElse(Progress.UNAVAILABLE);
    }

    private Progress inspect(Set<TopicPartition> partitions, ConsumerGroupDescription group,
                             Map<TopicPartition, OffsetAndMetadata> commits, Tail tail) {
        if (partitions.isEmpty()) {
            return Progress.UNAVAILABLE;
        }
        var owned = new HashSet<TopicPartition>();
        group.members().forEach(member -> owned.addAll(member.assignment().topicPartitions()));
        boolean covered = group.state() == ConsumerGroupState.STABLE && owned.containsAll(partitions);
        long lag = 0;
        var byPartition = new HashMap<Integer, Long>();
        boolean eligible = covered;
        for (var partition : partitions) {
            long first = tail.first().get(partition).offset();
            long end = tail.end().get(partition).offset();
            var offset = commits.get(partition);
            long next = offset == null ? first : offset.offset();
            long fresh = tail.fresh().get(partition).offset();
            if (first < 0 || next < first || next > end || fresh < -1 || fresh >= 0 && fresh < first) {
                return Progress.UNAVAILABLE;
            }
            long remaining = end - next;
            byPartition.put(partition.partition(), remaining);
            lag += remaining;
            eligible &= !KafkaBacklogGuard.isOverdue(next, end, fresh);
        }
        return new Progress(covered, eligible, lag, Map.copyOf(byPartition));
    }

    private static Set<TopicPartition> partitions(TopicDescription description) {
        var partitions = new HashSet<TopicPartition>();
        description.partitions().forEach(p -> partitions.add(new TopicPartition(description.name(), p.partition())));
        return partitions;
    }

    private KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> offsets(Set<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(partition -> request.put(partition, spec));
        return admin.listOffsets(request).all();
    }
}
