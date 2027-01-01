package com.mall.order.service;

import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.LocalPaymentTransactions.ConfirmedCapture;
import com.mall.order.service.LocalPaymentTransactions.PostingAction;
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
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class LocalCaptureBatcher {
    private static final int BATCH_LIMIT = LocalPaymentTransactions.DEFAULT_CAPTURE_BATCH_LIMIT;
    private static final int QUEUE_LIMIT = 64;
    private static final long WAIT_MILLIS = 120;
    private static final String METRIC = "mall.order.payment.capture.";

    private enum Turn { LEAD, SINGLE, COMMITTED }

    private enum Mode { LEGACY, CONFIRMED, DEFERRED }

    private static final class Ticket {
        final Mode mode;
        final ShardKey shard;
        final Delivery delivery;
        final ConfirmedPayment confirmation;
        final long start = System.nanoTime();
        final CompletableFuture<Turn> turn = new CompletableFuture<>();
        volatile PostingAction action;

        Ticket(Mode mode, ShardKey shard, Delivery delivery, ConfirmedPayment confirmation) {
            this.mode = mode;
            this.shard = shard;
            this.delivery = delivery;
            this.confirmation = confirmation;
        }
    }

    private static final class Lane {
        final ArrayDeque<Ticket> waiting = new ArrayDeque<>();
        int activeWorkers;
    }

    private final LocalPaymentTransactions transactions;
    private final Map<ShardKey, Lane> lanes = new HashMap<>();
    private final boolean enabled;
    private final int guardedPercent;
    private final boolean guardedBatches;
    private final int guardedBatchLimit;
    private final Timer guardedDuration;
    private final Timer lockedDuration;
    private final Counter guardedCommit;
    private final Counter guardedRecheck;
    private final boolean sharded;
    private final int workers;
    private final boolean assist;
    private final long waitMillis;
    private final Counter assistStarts;
    private final Counter committed;
    private final Counter batched;
    private final Counter largeBatches;
    private final Counter largeRows;
    private final Counter singles;
    private final Counter fallback;
    private final Counter failures;
    private final Counter bypass;
    private final Counter capacityExit;
    private final Counter timeoutExit;
    private final Counter interruptedExit;
    private final Timer queue;

    LocalCaptureBatcher(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry) {
        this(transactions, environment, registry, WAIT_MILLIS);
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry, long waitMillis) {
        this(transactions, OrderShardRouting.shardGroupedEnabled(environment)
                        && environment.getProperty("mall.order.payment.capture-batches", Boolean.class, false),
                OrderShardRouting.sharded(environment), registry, waitMillis, configuredWorkers(environment),
                OrderShardRouting.shardGroupedEnabled(environment)
                        ? environment.getProperty("mall.order.payment.guarded-capture-percent", Integer.class, 0) : 0,
                environment.getProperty("mall.order.payment.guarded-batches", Boolean.class, false),
                LocalPaymentTransactions.configuredGuardedBatchLimit(environment),
                configuredAssist(environment));
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, MeterRegistry registry, long waitMillis) {
        this(transactions, enabled, false, registry, waitMillis, 1);
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, MeterRegistry registry, long waitMillis, int workers) {
        this(transactions, enabled, false, registry, waitMillis, workers);
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, boolean sharded,
                        MeterRegistry registry, long waitMillis, int workers) {
        this(transactions, enabled, sharded, registry, waitMillis, workers, 0, false);
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, boolean sharded,
                        MeterRegistry registry, long waitMillis, int workers, int guardedPercent, boolean guardedBatches) {
        this(transactions, enabled, sharded, registry, waitMillis, workers, guardedPercent, guardedBatches, BATCH_LIMIT, false);
    }

    private LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, boolean sharded,
                                MeterRegistry registry, long waitMillis, int workers, int guardedPercent, boolean guardedBatches,
                                int guardedBatchLimit, boolean assist) {
        if (workers != 1 && workers != 2) {
            throw new IllegalArgumentException("mall.order.payment.capture-workers must be 1 or 2");
        }
        if (workers == 2 && !enabled) {
            throw new IllegalArgumentException("Two payment capture workers require capture batches and an eligible profile");
        }
        this.transactions = transactions;
        this.enabled = enabled;
        this.sharded = sharded;
        if (guardedPercent < 0 || guardedPercent > 100) {
            throw new IllegalArgumentException("mall.order.payment.guarded-capture-percent must be in 0..100");
        }
        if (guardedBatches && (!enabled || sharded || guardedPercent != 100)) {
            throw new IllegalArgumentException("Guarded batches require one database, capture batches and 100% guarded capture");
        }
        if (assist && (!guardedBatches || sharded || workers != 2)) {
            throw new IllegalArgumentException("Payment capture assist requires single-database guarded batches and two capture workers");
        }
        this.guardedBatches = guardedBatches;
        this.guardedBatchLimit = guardedBatchLimit;
        this.assist = assist;
        registry.gauge(METRIC + "guarded.batch.limit", this, batcher -> batcher.guardedBatchLimit);
        registry.gauge(METRIC + "guarded.batches.enabled", this, batcher -> batcher.guardedBatches ? 1 : 0);
        registry.gauge(METRIC + "assist.enabled", this, batcher -> batcher.assist ? 1 : 0);
        this.guardedPercent = guardedPercent;
        registry.gauge(METRIC + "guarded.percent", this, batcher -> batcher.guardedPercent);
        guardedDuration = registry.timer(METRIC + "single.duration", "strategy", "guarded");
        lockedDuration = registry.timer(METRIC + "single.duration", "strategy", "locked");
        guardedCommit = registry.counter(METRIC + "guarded.committed");
        guardedRecheck = registry.counter(METRIC + "guarded.rechecked");
        this.workers = enabled ? workers : 0;
        this.waitMillis = waitMillis;
        registry.gauge(METRIC + "enabled", this, batcher -> batcher.enabled ? 1.0 : 0.0);
        registry.gauge(METRIC + "workers", this, batcher -> batcher.workers);
        registry.gauge(METRIC + "shard_grouped", this, batcher -> batcher.enabled && batcher.sharded ? 1.0 : 0.0);
        assistStarts = registry.counter(METRIC + "assist.starts");
        committed = registry.counter(METRIC + "batches");
        batched = registry.counter(METRIC + "batched");
        largeBatches = registry.counter(METRIC + "large.batches");
        largeRows = registry.counter(METRIC + "large.rows");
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
    }

    private static int configuredWorkers(Environment environment) {
        return switch (environment.getProperty("mall.order.payment.capture-workers", "1")) {
            case "1" -> 1;
            case "2" -> 2;
            default -> throw new IllegalArgumentException("mall.order.payment.capture-workers must be 1 or 2");
        };
    }

    private static boolean configuredAssist(Environment environment) {
        String value = environment.getProperty("mall.order.payment.capture-assist", "false");
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        throw new IllegalArgumentException("mall.order.payment.capture-assist must be true or false");
    }

    void capture(long userId, String orderId) {
        submit(Mode.LEGACY, userId, orderId, null);
    }

    void captureConfirmed(long userId, String orderId, ConfirmedPayment confirmation) {
        submit(Mode.CONFIRMED, userId, orderId, Objects.requireNonNull(confirmation));
    }

    PostingAction captureForDelivery(long userId, String orderId, ConfirmedPayment confirmation) {
        return submit(Mode.DEFERRED, userId, orderId, Objects.requireNonNull(confirmation));
    }

    private PostingAction submit(Mode mode, long userId, String orderId, ConfirmedPayment confirmation) {
        if (!enabled || TransactionSynchronizationManager.isActualTransactionActive()) {
            return single(mode, userId, orderId, confirmation);
        }
        ShardKey shard = OrderShardRouting.tableKey(sharded, userId);
        var ticket = new Ticket(mode, shard, new Delivery(userId, orderId), confirmation);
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
                turn = lead(ticket);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        if (turn == Turn.SINGLE) {
            return single(mode, userId, orderId, confirmation);
        }
        return ticket.action;
    }

    private PostingAction single(Mode mode, long userId, String orderId, ConfirmedPayment confirmation) {
        PostingAction result;
        if (mode == Mode.LEGACY) {
            transactions.capture(userId, orderId, null);
            result = null;
        } else if (mode == Mode.CONFIRMED) {
            transactions.captureConfirmed(userId, orderId, confirmation.payAmount(), confirmation.couponId());
            result = null;
        } else {
            result = captureSingle(userId, orderId, confirmation);
        }
        count(singles, 1);
        return result;
    }

    static boolean inGuardedCohort(long userId, int percent) {
        return userId > 0 && Math.floorMod(userId, 100) * 37 % 100 < percent;
    }

    private PostingAction captureSingle(long userId, String orderId, ConfirmedPayment confirmation) {
        boolean guarded = inGuardedCohort(userId, guardedPercent);
        long started = System.nanoTime();
        try {
            if (guarded) {
                if (transactions.tryConfirmedCapture(userId, orderId, confirmation)) {
                    count(guardedCommit, 1);
                    return PostingAction.PUBLISH;
                }
                count(guardedRecheck, 1);
            }
            return transactions.captureForDelivery(userId, orderId, confirmation);
        } finally {
            try {
                (guarded ? guardedDuration : lockedDuration).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private synchronized Turn enqueue(Ticket ticket) {
        Lane lane = lanes.computeIfAbsent(ticket.shard, ignored -> new Lane());
        int immediateWorkers = assist ? 1 : workers;
        if (lane.activeWorkers < immediateWorkers) {
            lane.activeWorkers++;
            return Turn.LEAD;
        }
        if (lane.waiting.size() >= QUEUE_LIMIT) {
            count(bypass, 1);
            return Turn.SINGLE;
        }
        lane.waiting.addLast(ticket);
        if (assist && lane.activeWorkers == 1 && hasFullDeferredPrefix(lane)) {
            Ticket promoted = lane.waiting.removeFirst();
            lane.activeWorkers++;
            count(assistStarts, 1);
            promoted.turn.complete(Turn.LEAD);
        }
        return null;
    }

    private boolean hasFullDeferredPrefix(Lane lane) {
        if (lane.waiting.size() < guardedBatchLimit) {
            return false;
        }
        int count = 0;
        for (Ticket waiting : lane.waiting) {
            if (waiting.mode != Mode.DEFERRED) {
                return false;
            }
            if (++count == guardedBatchLimit) {
                return true;
            }
        }
        return false;
    }

    private Turn await(Ticket ticket) {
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
                    throw new IllegalStateException("Interrupted before payment capture", signal);
                }
                count(timeoutExit, 1);
                return Turn.SINGLE;
            }
            return ticket.turn.join();
        } catch (ExecutionException failure) {
            throw new IllegalStateException("Payment batch failed", failure.getCause());
        }
    }

    private synchronized boolean withdraw(Ticket ticket) {
        Lane lane = lanes.get(ticket.shard);
        if (lane == null || !lane.waiting.remove(ticket)) {
            return false;
        }
        if (lane.activeWorkers == 0 && lane.waiting.isEmpty()) {
            lanes.remove(ticket.shard, lane);
        }
        return true;
    }

    private synchronized List<Ticket> take(Ticket leader) {
        int limit = guardedBatches && leader.mode == Mode.DEFERRED ? guardedBatchLimit : BATCH_LIMIT;
        var batch = new ArrayList<Ticket>(limit);
        batch.add(leader);
        Lane lane = lanes.get(leader.shard);
        if (lane != null) {
            while (batch.size() < limit && !lane.waiting.isEmpty() && leader.mode == lane.waiting.getFirst().mode) {
                batch.add(lane.waiting.removeFirst());
            }
        }
        return batch;
    }

    private Turn lead(Ticket leader) {
        var batch = take(leader);
        try {
            long selectedAt = System.nanoTime();
            for (Ticket ticket : batch) {
                recordWait(ticket, selectedAt);
            }
            if (batch.size() == 1) {
                leader.action = single(leader.mode, leader.delivery.userId(), leader.delivery.orderId(), leader.confirmation);
                return Turn.COMMITTED;
            }
            boolean success;
            if (leader.mode == Mode.LEGACY) {
                success = transactions.captureBatch(batch.stream().map(ticket -> ticket.delivery).toList());
            } else if (leader.mode == Mode.CONFIRMED) {
                success = transactions.captureConfirmedBatch(batch.stream()
                        .map(ticket -> new ConfirmedCapture(ticket.delivery, ticket.confirmation)).toList());
            } else {
                var requests = batch.stream()
                        .map(ticket -> new ConfirmedCapture(ticket.delivery, ticket.confirmation)).toList();
                success = guardedBatches ? transactions.tryConfirmedCaptureBatch(requests)
                        : transactions.captureForDeliveryBatch(requests);
                if (guardedBatches && success) {
                    count(guardedCommit, batch.size());
                    if (batch.size() > BATCH_LIMIT) {
                        count(largeBatches, 1);
                        count(largeRows, batch.size());
                    }
                }
            }
            if (success) {
                count(committed, 1);
                count(batched, batch.size());
                if (leader.mode == Mode.DEFERRED) {
                    for (Ticket ticket : batch) {
                        ticket.action = PostingAction.PUBLISH;
                    }
                }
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
        if (assist && lane.activeWorkers > 1 && !hasFullDeferredPrefix(lane)) {
            lane.activeWorkers--;
            return;
        }
        Ticket next = lane.waiting.pollFirst();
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

    private void recordWait(Ticket ticket, long selectedAt) {
        try {
            queue.record(selectedAt - ticket.start, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }

    private static void count(Counter counter, int value) {
        try {
            counter.increment(value);
        } catch (RuntimeException ignored) {
        }
    }
}
