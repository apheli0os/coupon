package com.mall.order.service.impl;

import com.mall.common.message.CouponLockResult;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.service.OrderShardRouting;
import com.mall.order.service.OrderShardRouting.ShardKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.core.env.Environment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Predicate;

final class LocalCouponBindBatcher {
    static final int BATCH_LIMIT = 16;
    private static final int QUEUE_LIMIT = 64;
    private static final long WAIT_MILLIS = 120;
    private static final String METRIC = "mall.order.coupon.bind.";

    record BindRequest(SeckillOrder order, long userId, CouponLockResult lock) { }

    private enum Turn { LEAD, SINGLE, COMMITTED }

    private static final class Ticket<R> {
        final ShardKey shard;
        final BindRequest request;
        final long start = System.nanoTime();
        final CompletableFuture<Turn> turn = new CompletableFuture<>();
        volatile R result;

        Ticket(ShardKey shard, BindRequest request) {
            this.shard = shard;
            this.request = request;
        }
    }

    private static final class Lane {
        final ArrayDeque<Ticket<?>> waiting = new ArrayDeque<>();
        int activeWorkers;
    }

    private final Predicate<List<BindRequest>> batchExecutor;
    private final Map<ShardKey, Lane> lanes = new HashMap<>();
    private final boolean enabled;
    private final boolean sharded;
    private final int workers;
    private final long waitMillis;
    private final Counter committed;
    private final Counter batched;
    private final Counter singles;
    private final Counter fallback;
    private final Counter failures;
    private final Counter bypass;
    private final Counter capacityExit;
    private final Counter timeoutExit;
    private final Counter interruptedExit;
    private final Timer queue;

    LocalCouponBindBatcher(Predicate<List<BindRequest>> batchExecutor, Environment environment, MeterRegistry registry) {
        this(batchExecutor, OrderShardRouting.shardGroupedEnabled(environment)
                        && environment.getProperty("mall.order.coupon.bind-batches", Boolean.class, false),
                OrderShardRouting.sharded(environment), registry, WAIT_MILLIS, configuredWorkers(environment));
    }

    LocalCouponBindBatcher(Predicate<List<BindRequest>> batchExecutor, boolean enabled, MeterRegistry registry,
                           long waitMillis, int workers) {
        this(batchExecutor, enabled, false, registry, waitMillis, workers);
    }

    LocalCouponBindBatcher(Predicate<List<BindRequest>> batchExecutor, boolean enabled, boolean sharded,
                           MeterRegistry registry, long waitMillis, int workers) {
        if (workers != 1 && workers != 2) {
            throw new IllegalArgumentException("mall.order.coupon.bind-workers must be 1 or 2");
        }
        if (workers == 2 && !enabled) {
            throw new IllegalArgumentException("Two coupon bind workers require bind batches and an eligible profile");
        }
        this.batchExecutor = batchExecutor;
        this.enabled = enabled;
        this.sharded = sharded;
        this.workers = enabled ? workers : 0;
        this.waitMillis = waitMillis;
        if (registry != null) {
            registry.gauge(METRIC + "enabled", this, batcher -> batcher.enabled ? 1.0 : 0.0);
            registry.gauge(METRIC + "workers", this, batcher -> batcher.workers);
            registry.gauge(METRIC + "shard_grouped", this, batcher -> batcher.enabled && batcher.sharded ? 1.0 : 0.0);
            committed = registry.counter(METRIC + "batches");
            batched = registry.counter(METRIC + "batched");
            singles = registry.counter(METRIC + "singles");
            fallback = registry.counter(METRIC + "fallback");
            failures = registry.counter(METRIC + "failures");
            bypass = registry.counter(METRIC + "bypass");
            capacityExit = registry.counter(METRIC + "queue.exit", "reason", "capacity");
            timeoutExit = registry.counter(METRIC + "queue.exit", "reason", "timeout");
            interruptedExit = registry.counter(METRIC + "queue.exit", "reason", "interrupted");
            queue = Timer.builder(METRIC + "queue")
                    .serviceLevelObjectives(Duration.ofMillis(20), Duration.ofMillis(50),
                            Duration.ofMillis(WAIT_MILLIS), Duration.ofMillis(500))
                    .register(registry);
        } else {
            committed = null;
            batched = null;
            singles = null;
            fallback = null;
            failures = null;
            bypass = null;
            capacityExit = null;
            timeoutExit = null;
            interruptedExit = null;
            queue = null;
        }
    }

    private static int configuredWorkers(Environment environment) {
        return switch (environment.getProperty("mall.order.coupon.bind-workers", "1")) {
            case "1" -> 1;
            case "2" -> 2;
            default -> throw new IllegalArgumentException("mall.order.coupon.bind-workers must be 1 or 2");
        };
    }

    <R> R bind(BindRequest request, Function<BindRequest, R> singleExecutor, Function<BindRequest, R> onCommitted) {
        if (!enabled || TransactionSynchronizationManager.isActualTransactionActive()) {
            return executeSingle(request, singleExecutor);
        }
        ShardKey shard = OrderShardRouting.tableKey(sharded, request.userId());
        var ticket = new Ticket<R>(shard, request);
        Turn turn = enqueue(ticket);
        if (turn == Turn.SINGLE) {
            recordWait(ticket, System.nanoTime());
            count(capacityExit, 1);
        } else if (turn == null) {
            turn = await(ticket);
        }
        if (turn == Turn.LEAD) {
            boolean interrupted = Thread.interrupted();
            try {
                turn = lead(ticket, singleExecutor, onCommitted);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        if (turn == Turn.SINGLE) {
            return executeSingle(request, singleExecutor);
        }
        return ticket.result != null ? ticket.result : onCommitted.apply(request);
    }

    private <R> R executeSingle(BindRequest request, Function<BindRequest, R> singleExecutor) {
        R result = singleExecutor.apply(request);
        count(singles, 1);
        return result;
    }

    private synchronized Turn enqueue(Ticket<?> ticket) {
        Lane lane = lanes.computeIfAbsent(ticket.shard, ignored -> new Lane());
        if (lane.activeWorkers < workers) {
            lane.activeWorkers++;
            return Turn.LEAD;
        }
        if (lane.waiting.size() >= QUEUE_LIMIT) {
            count(bypass, 1);
            return Turn.SINGLE;
        }
        lane.waiting.addLast(ticket);
        return null;
    }

    private Turn await(Ticket<?> ticket) {
        try {
            return ticket.turn.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | InterruptedException signal) {
            if (signal instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (withdraw(ticket)) {
                recordWait(ticket, System.nanoTime());
                count(bypass, 1);
                if (signal instanceof InterruptedException) {
                    count(interruptedExit, 1);
                    throw new IllegalStateException("Interrupted before coupon bind", signal);
                }
                count(timeoutExit, 1);
                return Turn.SINGLE;
            }
            return ticket.turn.join();
        } catch (ExecutionException failure) {
            throw new IllegalStateException("Coupon bind batch failed", failure.getCause());
        }
    }

    private synchronized boolean withdraw(Ticket<?> ticket) {
        Lane lane = lanes.get(ticket.shard);
        if (lane == null || !lane.waiting.remove(ticket)) {
            return false;
        }
        if (lane.activeWorkers == 0 && lane.waiting.isEmpty()) {
            lanes.remove(ticket.shard, lane);
        }
        return true;
    }

    private synchronized List<Ticket<?>> take(Ticket<?> leader) {
        var batch = new ArrayList<Ticket<?>>(BATCH_LIMIT);
        batch.add(leader);
        Lane lane = lanes.get(leader.shard);
        if (lane != null) {
            while (batch.size() < BATCH_LIMIT && !lane.waiting.isEmpty()) {
                batch.add(lane.waiting.removeFirst());
            }
        }
        return batch;
    }

    private <R> Turn lead(Ticket<R> leader, Function<BindRequest, R> singleExecutor, Function<BindRequest, R> onCommitted) {
        var batch = take(leader);
        try {
            long selectedAt = System.nanoTime();
            for (Ticket<?> ticket : batch) {
                recordWait(ticket, selectedAt);
            }
            if (batch.size() == 1) {
                leader.result = executeSingle(leader.request, singleExecutor);
                return Turn.COMMITTED;
            }
            boolean success = batchExecutor.test(batch.stream().map(ticket -> ticket.request).toList());
            if (success) {
                count(committed, 1);
                count(batched, batch.size());
                leader.result = onCommitted.apply(leader.request);
            } else {
                count(fallback, batch.size());
            }
            Turn result = success ? Turn.COMMITTED : Turn.SINGLE;
            for (int i = 1; i < batch.size(); i++) {
                batch.get(i).turn.complete(result);
            }
            return result;
        } catch (RuntimeException | Error failure) {
            if (batch.size() > 1) {
                count(failures, batch.size());
                for (int i = 1; i < batch.size(); i++) {
                    batch.get(i).turn.completeExceptionally(failure);
                }
            }
            throw failure;
        } finally {
            handoff(leader.shard);
        }
    }

    private synchronized void handoff(ShardKey shard) {
        Lane lane = lanes.get(shard);
        if (lane == null) {
            return;
        }
        Ticket<?> next = lane.waiting.pollFirst();
        if (next == null) {
            lane.activeWorkers--;
            if (lane.activeWorkers == 0) {
                lanes.remove(shard, lane);
            }
        } else {
            next.turn.complete(Turn.LEAD);
        }
    }

    synchronized int queued() {
        int total = 0;
        for (Lane lane : lanes.values()) {
            total += lane.waiting.size();
        }
        return total;
    }

    synchronized int activeLanes() {
        return lanes.size();
    }

    private void recordWait(Ticket<?> ticket, long selectedAt) {
        if (queue == null) {
            return;
        }
        try {
            queue.record(selectedAt - ticket.start, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }

    private static void count(Counter counter, int value) {
        if (counter == null) {
            return;
        }
        try {
            counter.increment(value);
        } catch (RuntimeException ignored) {
        }
    }
}
