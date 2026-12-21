package com.mall.seckill.service;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

final class ActivityBatchCoalescer<T, R> {
    private final ConcurrentHashMap<Long, ArrayDeque<Waiter<T, R>>> queues = new ConcurrentHashMap<>();

    R submit(long activityId, T item, int batchSize, Function<List<T>, List<R>> process) {
        return submit(activityId, item, batchSize, 192, Duration.ofSeconds(2), process);
    }

    R submit(long activityId, T item, int batchSize, int capacity, Duration timeout, Function<List<T>, List<R>> process) {
        var waiter = new Waiter<T, R>(item);
        queues.compute(activityId, (id, queue) -> {
            if (queue == null) {
                waiter.turn.complete(Turn.INITIAL);
                return new ArrayDeque<>();
            }
            if (queue.size() >= capacity) {
                throw new QueueRejected(false);
            }
            queue.addLast(waiter);
            return queue;
        });
        Turn turn = awaitTurn(activityId, waiter, timeout);
        if (turn == Turn.INITIAL || turn == Turn.PROMOTED) {
            lead(activityId, waiter, turn, batchSize, process);
        }
        try {
            return waiter.result.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (failure.getCause() instanceof Error error) {
                throw error;
            }
            throw failure;
        }
    }

    int activeCount() {
        return queues.size();
    }

    int queuedCount(long activityId) {
        var count = new AtomicInteger();
        queues.computeIfPresent(activityId, (id, queue) -> {
            count.set(queue.size());
            return queue;
        });
        return count.get();
    }

    static final class QueueRejected extends CancellationException {
        private final boolean timedOut;

        QueueRejected(boolean timedOut) {
            this.timedOut = timedOut;
        }

        boolean timedOut() {
            return timedOut;
        }
    }

    private Turn awaitTurn(long activityId, Waiter<T, R> waiter, Duration timeout) {
        try {
            return waiter.turn.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeoutReached) {
            queues.computeIfPresent(activityId, (id, queue) -> {
                if (queue.remove(waiter)) {
                    waiter.result.completeExceptionally(new QueueRejected(true));
                    waiter.turn.complete(Turn.MEMBER);
                }
                return queue;
            });
            return waiter.turn.join();
        } catch (InterruptedException interrupted) {
            try {
                queues.computeIfPresent(activityId, (id, queue) -> {
                    if (queue.remove(waiter)) {
                        waiter.result.cancel(false);
                        return queue;
                    }
                    Turn turn = waiter.turn.getNow(null);
                    if (turn == Turn.INITIAL || turn == Turn.PROMOTED) {
                        waiter.result.cancel(false);
                        return handoff(queue);
                    }
                    return queue;
                });
                return Turn.MEMBER;
            } finally {
                Thread.currentThread().interrupt();
            }
        } catch (ExecutionException failure) {
            throw new IllegalStateException("Admission turn failed", failure);
        }
    }

    private void lead(long activityId, Waiter<T, R> waiter, Turn turn, int batchSize, Function<List<T>, List<R>> process) {
        List<Waiter<T, R>> batch = List.of(waiter);
        try {
            if (Thread.currentThread().isInterrupted()) {
                throw new CancellationException();
            }
            if (turn == Turn.PROMOTED) {
                var members = new ArrayList<Waiter<T, R>>(batchSize);
                members.add(waiter);
                batch = members;
                queues.computeIfPresent(activityId, (id, queue) -> {
                    while (members.size() < batchSize && !queue.isEmpty()) {
                        members.add(queue.removeFirst());
                    }
                    return queue;
                });
            }
            List<R> results = process.apply(batch.stream().map(Waiter::item).toList());
            if (results.size() != batch.size()) {
                throw new IllegalStateException("Admission batch returned the wrong number of results");
            }
            for (int index = 0; index < batch.size(); index++) {
                batch.get(index).result.complete(results.get(index));
            }
        } catch (RuntimeException | Error failure) {
            batch.forEach(member -> member.result.completeExceptionally(failure));
        } finally {
            batch.forEach(member -> member.turn.complete(Turn.MEMBER));
            queues.computeIfPresent(activityId, (id, queue) -> handoff(queue));
        }
    }

    private ArrayDeque<Waiter<T, R>> handoff(ArrayDeque<Waiter<T, R>> queue) {
        var next = queue.pollFirst();
        if (next == null) {
            return null;
        }
        next.turn.complete(Turn.PROMOTED);
        return queue;
    }

    private enum Turn { INITIAL, PROMOTED, MEMBER }

    private static final class Waiter<T, R> {
        private final T item;
        private final CompletableFuture<Turn> turn = new CompletableFuture<>();
        private final CompletableFuture<R> result = new CompletableFuture<>();

        private Waiter(T item) {
            this.item = item;
        }

        private T item() {
            return item;
        }
    }
}
