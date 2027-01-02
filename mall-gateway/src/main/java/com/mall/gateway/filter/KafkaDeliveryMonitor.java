package com.mall.gateway.filter;

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

final class KafkaDeliveryMonitor {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaDeliveryMonitor.class);
    private static final String SALES = "seckill-sold-counter-group";

    record Snapshot(boolean ready, long lag, Map<Integer, Long> partitionLag, String reason,
                    boolean covered, boolean hardStop, long salesLag) { }

    private record Lane(String stage, String group, String topic) { }

    private record Tail(Map<TopicPartition, ListOffsetsResultInfo> first, Map<TopicPartition, ListOffsetsResultInfo> end,
                        Map<TopicPartition, ListOffsetsResultInfo> fresh) {
        static final Tail EMPTY = new Tail(Map.of(), Map.of(), Map.of());
    }

    private record Progress(boolean covered, boolean ready, long lag, Map<Integer, Long> partitions) {
        static final Progress UNAVAILABLE = new Progress(false, false, -1, Map.of());

        String reason(String stage) {
            if (lag < 0) {
                return "unavailable";
            }
            return stage + (covered ? "_overdue" : "_uncovered");
        }
    }

    private record Probe(Map<String, Set<TopicPartition>> required, Set<TopicPartition> all,
                         Map<Lane, ConsumerGroupDescription> membership,
                         Map<Lane, Map<TopicPartition, OffsetAndMetadata>> positions,
                         Tail tail, Map<Lane, Progress> progress, Set<Lane> failed) { }

    private record TimedObservation(Map<Lane, Progress> lanes, long measuredAt, long staleAfterNanos) {
        static final TimedObservation EMPTY = new TimedObservation(Map.of(), 0, 0);

        Progress progress(Lane lane, long now) {
            if (lanes.isEmpty() || staleAfterNanos > 0 && !KafkaBacklogGuard.isFresh(measuredAt, now, staleAfterNanos)) {
                return Progress.UNAVAILABLE;
            }
            return lanes.getOrDefault(lane, Progress.UNAVAILABLE);
        }
    }

    private final Admin orderAdmin;
    private final Admin salesAdmin;
    private final String topic;
    private final String created;
    private final List<Lane> lanes;
    private final List<Lane> orderLanes;
    private final List<Lane> salesLanes;
    private final MeterRegistry metrics;
    private final Clock clock;
    private final BacklogAdmission.SalesPolicy salesPolicy;
    private final boolean skipCaughtUpOffsets;
    private final Counter offsetsSkipped;
    private final ExecutorService salesExecutor;
    private volatile Map<Lane, Progress> orderObservations = Map.of();
    private volatile TimedObservation salesObservation = TimedObservation.EMPTY;
    private final AtomicBoolean salesPending = new AtomicBoolean();

    KafkaDeliveryMonitor(Admin orderAdmin, Admin salesAdmin, String topic, String group, String created,
                         boolean peer, MeterRegistry metrics, BacklogAdmission.SalesPolicy salesPolicy) {
        this(orderAdmin, salesAdmin, topic, group, created, peer, metrics, salesPolicy, false);
    }

    KafkaDeliveryMonitor(Admin orderAdmin, Admin salesAdmin, String topic, String group, String created,
                         boolean peer, MeterRegistry metrics, BacklogAdmission.SalesPolicy salesPolicy,
                         boolean skipCaughtUpOffsets) {
        this.orderAdmin = orderAdmin;
        this.salesAdmin = salesAdmin;
        this.topic = topic;
        this.created = created;
        this.metrics = metrics;
        this.clock = metrics.config().clock();
        this.salesPolicy = salesPolicy;
        this.skipCaughtUpOffsets = skipCaughtUpOffsets;
        this.offsetsSkipped = metrics.counter("mall.gateway.delivery.offsets_skipped");
        Gauge.builder("mall.gateway.delivery.skip_caught_up_offsets", this,
                monitor -> monitor.skipCaughtUpOffsets ? 1 : 0).register(metrics);
        this.salesExecutor = salesPolicy == BacklogAdmission.SalesPolicy.OBSERVE
                ? Executors.newSingleThreadExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "kafka-sales-observer");
                    thread.setDaemon(true);
                    return thread;
                })
                : null;
        List<Lane> configured = new ArrayList<>();
        configured.add(new Lane("order", group, topic));
        configured.add(new Lane("sales", SALES, created));
        if (peer) {
            configured.add(new Lane("order", group + "-peer", topic));
            configured.add(new Lane("sales", SALES + "-peer", created));
        }
        this.lanes = List.copyOf(configured);
        this.orderLanes = this.lanes.stream().filter(lane -> "order".equals(lane.stage())).toList();
        this.salesLanes = this.lanes.stream().filter(lane -> "sales".equals(lane.stage())).toList();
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
        if ("sales".equals(lane.stage())) {
            return salesObservation.progress(lane, clock.monotonicTime());
        }
        return orderObservations.getOrDefault(lane, Progress.UNAVAILABLE);
    }

    void invalidate() {
        orderObservations = Map.of();
        if (salesPolicy == BacklogAdmission.SalesPolicy.ENFORCE) {
            salesObservation = TimedObservation.EMPTY;
        }
    }

    void close() {
        if (salesExecutor != null) {
            salesExecutor.shutdownNow();
        }
    }

    boolean salesIdle() {
        return !salesPending.get();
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
        boolean enforceSales = salesPolicy == BacklogAdmission.SalesPolicy.ENFORCE;
        List<String> topics = enforceSales ? List.of(topic, created) : List.of(topic);
        List<Lane> selectedLanes = enforceSales ? lanes : orderLanes;
        Probe probe = sample(orderAdmin, topics, selectedLanes, cutoff, deadline);
        if (probe.all().isEmpty()) {
            invalidate();
            return new Snapshot(false, -1, Map.of(), "unavailable", false, true,
                    enforceSales ? -1 : best("sales").lag());
        }
        var orderCurrent = new HashMap<Lane, Progress>();
        var salesCurrent = new HashMap<Lane, Progress>();
        probe.progress().forEach((lane, progress) -> {
            if ("sales".equals(lane.stage())) {
                salesCurrent.put(lane, progress);
            } else {
                orderCurrent.put(lane, progress);
            }
        });
        orderObservations = Map.copyOf(orderCurrent);
        if (enforceSales) {
            salesObservation = new TimedObservation(Map.copyOf(salesCurrent), clock.monotonicTime(), 0);
        }
        var orders = best("order");
        var sales = best("sales");
        String reason = !orders.ready() ? orders.reason("order")
                : enforceSales && !sales.ready() ? sales.reason("sales") : "recovering";
        boolean ready = orders.ready() && (!enforceSales || sales.ready());
        boolean covered = orders.covered() && (!enforceSales || sales.covered());
        boolean hardStop = !ready;
        if (!ready && covered && hardCutoff != null) {
            Set<TopicPartition> hardTargets = skipCaughtUpOffsets ? probe.tail().first().keySet() : probe.all();
            Map<TopicPartition, ListOffsetsResultInfo> hardFresh = hardTargets.isEmpty()
                    ? Map.of()
                    : await(offsets(orderAdmin, hardTargets, OffsetSpec.forTimestamp(hardCutoff)), deadline);
            var hard = new Tail(probe.tail().first(), probe.tail().end(), hardFresh);
            hardStop = !withinLimit("order", probe.required(), probe.membership(), probe.positions(), hard)
                    || enforceSales && !withinLimit("sales", probe.required(), probe.membership(), probe.positions(), hard);
        }
        return new Snapshot(ready, orders.lag(), orders.partitions(), reason, covered, hardStop, sales.lag());
    }

    void observeSales(long cutoff, long staleAfterNanos) {
        if (salesExecutor == null || salesExecutor.isShutdown() || !salesPending.compareAndSet(false, true)) {
            return;
        }
        try {
            salesExecutor.execute(() -> refreshSales(cutoff, staleAfterNanos));
        } catch (RejectedExecutionException rejected) {
            salesPending.set(false);
        }
    }

    private void refreshSales(long cutoff, long staleAfterNanos) {
        long started = clock.monotonicTime();
        long deadline = System.nanoTime() + Math.min(staleAfterNanos, TimeUnit.SECONDS.toNanos(2));
        try {
            Probe probe = sample(salesAdmin, List.of(created), salesLanes, cutoff, deadline);
            long completed = clock.monotonicTime();
            if (probe.all().isEmpty() || !KafkaBacklogGuard.isFresh(started, completed, staleAfterNanos)) {
                failSales(probe.failed(), null);
                return;
            }
            salesObservation = new TimedObservation(probe.progress(), started, staleAfterNanos);
        } catch (InterruptedException interrupted) {
            failSales(Set.of(), interrupted);
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            failSales(Set.of(), failure);
        } finally {
            salesPending.set(false);
        }
    }

    private Probe sample(Admin client, List<String> topics, List<Lane> selectedLanes, long cutoff, long deadline)
            throws ExecutionException, InterruptedException, TimeoutException {
        var descriptions = client.describeTopics(topics).topicNameValues();
        var assignments = client.describeConsumerGroups(selectedLanes.stream().map(Lane::group).toList()).describedGroups();
        var commits = new HashMap<Lane, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>>();
        for (Lane lane : selectedLanes) {
            commits.put(lane, client.listConsumerGroupOffsets(lane.group()).partitionsToOffsetAndMetadata());
        }
        var required = new HashMap<String, Set<TopicPartition>>();
        var all = new HashSet<TopicPartition>();
        for (String name : topics) {
            var topicPartitions = partitions(await(descriptions.get(name), deadline));
            required.put(name, topicPartitions);
            all.addAll(topicPartitions);
        }
        if (all.isEmpty()) {
            return new Probe(Map.copyOf(required), Set.of(), Map.of(), Map.of(), Tail.EMPTY, Map.of(), Set.of());
        }
        var membership = new HashMap<Lane, ConsumerGroupDescription>();
        var positions = new HashMap<Lane, Map<TopicPartition, OffsetAndMetadata>>();
        var failed = new HashSet<Lane>();
        for (Lane lane : selectedLanes) {
            try {
                membership.put(lane, await(assignments.get(lane.group()), deadline));
                positions.put(lane, await(commits.get(lane), deadline));
            } catch (ExecutionException failure) {
                failed.add(lane);
                recordSampleError(lane);
            }
        }
        if (positions.isEmpty()) {
            return new Probe(Map.copyOf(required), Set.copyOf(all), Map.of(), Map.of(), Tail.EMPTY, Map.of(), Set.copyOf(failed));
        }
        Tail tail;
        if (skipCaughtUpOffsets) {
            var ends = await(offsets(client, all, OffsetSpec.latest()), deadline);
            var lagging = laggingPartitions(all, required, positions, ends);
            int skipped = all.size() - lagging.size();
            if (skipped > 0) {
                offsetsSkipped.increment(skipped);
            }
            if (lagging.isEmpty()) {
                tail = new Tail(Map.of(), ends, Map.of());
            } else {
                var starts = offsets(client, lagging, OffsetSpec.earliest());
                var threshold = offsets(client, lagging, OffsetSpec.forTimestamp(cutoff));
                tail = new Tail(await(starts, deadline), ends, await(threshold, deadline));
            }
        } else {
            var starts = offsets(client, all, OffsetSpec.earliest());
            var ends = offsets(client, all, OffsetSpec.latest());
            var threshold = offsets(client, all, OffsetSpec.forTimestamp(cutoff));
            tail = new Tail(await(starts, deadline), await(ends, deadline), await(threshold, deadline));
        }
        var current = new HashMap<Lane, Progress>();
        positions.forEach((lane, offsets) -> current.put(lane,
                inspect(required.get(lane.topic()), membership.get(lane), offsets, tail)));
        return new Probe(Map.copyOf(required), Set.copyOf(all), membership, positions, tail, Map.copyOf(current), Set.copyOf(failed));
    }

    private void failSales(Set<Lane> alreadyRecorded, Throwable error) {
        salesObservation = TimedObservation.EMPTY;
        for (Lane lane : salesLanes) {
            if (!alreadyRecorded.contains(lane)) {
                recordSampleError(lane);
            }
        }
        if (error != null) {
            LOG.debug("Could not refresh observed sales delivery sample for {}", created, error);
        }
    }

    private void recordSampleError(Lane lane) {
        metrics.counter("mall.gateway.delivery.sample.errors", "stage", lane.stage(), "group", lane.group()).increment();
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
            var endInfo = tail.end().get(partition);
            if (endInfo == null) {
                return Progress.UNAVAILABLE;
            }
            long end = endInfo.offset();
            var offset = commits.get(partition);
            var firstInfo = tail.first().get(partition);
            var freshInfo = tail.fresh().get(partition);
            if (skipCaughtUpOffsets && firstInfo == null && freshInfo == null) {
                if (end < 0 || offset == null || offset.offset() != end) {
                    return Progress.UNAVAILABLE;
                }
                byPartition.put(partition.partition(), 0L);
                continue;
            }
            if (firstInfo == null || freshInfo == null) {
                return Progress.UNAVAILABLE;
            }
            long first = firstInfo.offset();
            long next = offset == null ? first : offset.offset();
            long fresh = freshInfo.offset();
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

    private static Set<TopicPartition> laggingPartitions(
            Set<TopicPartition> all,
            Map<String, Set<TopicPartition>> required,
            Map<Lane, Map<TopicPartition, OffsetAndMetadata>> positions,
            Map<TopicPartition, ListOffsetsResultInfo> ends) {
        var lagging = new HashSet<TopicPartition>();
        for (var partition : all) {
            var endInfo = ends.get(partition);
            if (endInfo == null || endInfo.offset() < 0) {
                lagging.add(partition);
                continue;
            }
            long end = endInfo.offset();
            for (var entry : positions.entrySet()) {
                if (!required.get(entry.getKey().topic()).contains(partition)) {
                    continue;
                }
                var commit = entry.getValue().get(partition);
                if (commit == null || commit.offset() != end) {
                    lagging.add(partition);
                    break;
                }
            }
        }
        return lagging;
    }

    private static Set<TopicPartition> partitions(TopicDescription description) {
        var partitions = new HashSet<TopicPartition>();
        description.partitions().forEach(p -> partitions.add(new TopicPartition(description.name(), p.partition())));
        return partitions;
    }

    private KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> offsets(
            Admin client, Set<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(partition -> request.put(partition, spec));
        return client.listOffsets(request).all();
    }
}
