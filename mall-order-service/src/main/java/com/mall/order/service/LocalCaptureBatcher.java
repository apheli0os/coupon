package com.mall.order.service;

import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.service.LocalPaymentTransactions.ConfirmedCapture;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class LocalCaptureBatcher {
    private static final int BATCH_LIMIT = 16;
    private static final int QUEUE_LIMIT = 64;
    private static final long WAIT_MILLIS = 120;
    private static final String METRIC = "mall.order.payment.capture.";

    private enum Turn { LEAD, SINGLE, COMMITTED }

    private static final class Ticket {
        final Delivery delivery;
        final ConfirmedPayment confirmation;
        final long start = System.nanoTime();
        final CompletableFuture<Turn> turn = new CompletableFuture<>();

        Ticket(Delivery delivery, ConfirmedPayment confirmation) {
            this.delivery = delivery;
            this.confirmation = confirmation;
        }
    }

    private final LocalPaymentTransactions transactions;
    private final ArrayDeque<Ticket> waiting = new ArrayDeque<>();
    private final boolean enabled;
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
    private int activeWorkers;

    LocalCaptureBatcher(LocalPaymentTransactions transactions, Environment environment, MeterRegistry registry) {
        this(transactions, !environment.acceptsProfiles(Profiles.of("sharding"))
                && environment.getProperty("mall.order.payment.capture-batches", Boolean.class, false),
                registry, WAIT_MILLIS, configuredWorkers(environment));
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, MeterRegistry registry, long waitMillis) {
        this(transactions, enabled, registry, waitMillis, 1);
    }

    LocalCaptureBatcher(LocalPaymentTransactions transactions, boolean enabled, MeterRegistry registry, long waitMillis, int workers) {
        if (workers != 1 && workers != 2) {
            throw new IllegalArgumentException("mall.order.payment.capture-workers must be 1 or 2");
        }
        if (workers == 2 && !enabled) {
            throw new IllegalArgumentException("Two payment capture workers require capture batches and a non-sharded profile");
        }
        this.transactions = transactions;
        this.enabled = enabled;
        this.workers = enabled ? workers : 0;
        this.waitMillis = waitMillis;
        registry.gauge(METRIC + "enabled", this, batcher -> batcher.enabled ? 1.0 : 0.0);
        registry.gauge(METRIC + "workers", this, batcher -> batcher.workers);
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
    }

    private static int configuredWorkers(Environment environment) {
        return switch (environment.getProperty("mall.order.payment.capture-workers", "1")) {
            case "1" -> 1;
            case "2" -> 2;
            default -> throw new IllegalArgumentException("mall.order.payment.capture-workers must be 1 or 2");
        };
    }

    void capture(long userId, String orderId) {
        submit(userId, orderId, null);
    }

    void captureConfirmed(long userId, String orderId, ConfirmedPayment confirmation) {
        submit(userId, orderId, Objects.requireNonNull(confirmation));
    }

    private void submit(long userId, String orderId, ConfirmedPayment confirmation) {
        if (!enabled || TransactionSynchronizationManager.isActualTransactionActive()) {
            single(userId, orderId, confirmation);
            return;
        }
        var ticket = new Ticket(new Delivery(userId, orderId), confirmation);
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
            single(userId, orderId, confirmation);
        }
    }

    private void single(long userId, String orderId, ConfirmedPayment confirmation) {
        if (confirmation == null) {
            transactions.capture(userId, orderId, null);
        } else {
            transactions.captureConfirmed(userId, orderId, confirmation.payAmount(), confirmation.couponId());
        }
        count(singles, 1);
    }

    private synchronized Turn enqueue(Ticket ticket) {
        if (activeWorkers < workers) {
            activeWorkers++;
            return Turn.LEAD;
        }
        if (waiting.size() >= QUEUE_LIMIT) {
            count(bypass, 1);
            return Turn.SINGLE;
        }
        waiting.addLast(ticket);
        return null;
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
        return waiting.remove(ticket);
    }

    private synchronized List<Ticket> take(Ticket leader) {
        var batch = new ArrayList<Ticket>(BATCH_LIMIT);
        batch.add(leader);
        while (batch.size() < BATCH_LIMIT && !waiting.isEmpty()
                && (leader.confirmation == null) == (waiting.getFirst().confirmation == null)) {
            batch.add(waiting.removeFirst());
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
                single(leader.delivery.userId(), leader.delivery.orderId(), leader.confirmation);
                return Turn.COMMITTED;
            }
            boolean success = leader.confirmation == null
                    ? transactions.captureBatch(batch.stream().map(ticket -> ticket.delivery).toList())
                    : transactions.captureConfirmedBatch(batch.stream()
                            .map(ticket -> new ConfirmedCapture(ticket.delivery, ticket.confirmation)).toList());
            if (success) {
                count(committed, 1);
                count(batched, batch.size());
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
            handoff();
        }
    }

    private synchronized void handoff() {
        Ticket next = waiting.pollFirst();
        if (next == null) {
            activeWorkers--;
        } else {
            next.turn.complete(Turn.LEAD);
        }
    }

    synchronized int queued() {
        return waiting.size();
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
