package com.mall.coupon.service.impl;

import jakarta.annotation.PreDestroy;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

@Component
public final class CouponIssueShardExecutor implements AutoCloseable {
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final Semaphore permits;
    private final ThreadPoolExecutor pool;

    public CouponIssueShardExecutor(@Value("${mall.coupon.issue.shard-parallelism:2}") int parallelism) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("Coupon shard parallelism must be positive");
        }
        permits = new Semaphore(parallelism, true);
        var sequence = new AtomicInteger();
        pool = new ThreadPoolExecutor(parallelism, parallelism, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(parallelism),
                task -> new Thread(task, "coupon-issue-shard-" + sequence.incrementAndGet()),
                (task, executor) -> task.run());
    }

    <T> void execute(Collection<T> shards, Consumer<T> action) {
        lifecycle.readLock().lock();
        try {
            if (pool.isShutdown()) {
                throw new RejectedExecutionException("Coupon shard executor closed");
            }
            if (shards.size() == 1 || pool.getMaximumPoolSize() == 1) {
                var failures = new Failures();
                for (var shard : shards) {
                    failures.attempt(() -> limited(() -> action.accept(shard)));
                }
                failures.propagate();
                return;
            }
            parallel(shards, action);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private <T> void parallel(Collection<T> shards, Consumer<T> action) {
        var context = MDC.getCopyOfContextMap();
        var pending = new ArrayList<CompletableFuture<Void>>(shards.size());
        var failures = new Failures();
        try {
            for (var shard : shards) {
                pending.add(CompletableFuture.runAsync(() -> {
                    var previous = MDC.getCopyOfContextMap();
                    try {
                        restoreContext(context);
                        limited(() -> action.accept(shard));
                    } finally {
                        restoreContext(previous);
                    }
                }, pool));
            }
        } catch (RuntimeException | Error failure) {
            failures.add(failure);
        }
        for (var task : pending) {
            try {
                task.join();
            } catch (CompletionException error) {
                failures.add(error.getCause() == null ? error : error.getCause());
            } catch (RuntimeException failure) {
                failures.add(failure);
            }
        }
        failures.propagate();
    }

    private static void restoreContext(Map<String, String> context) {
        if (context == null) {
            MDC.clear();
        } else {
            MDC.setContextMap(context);
        }
    }

    private void limited(Runnable task) {
        permits.acquireUninterruptibly();
        try {
            task.run();
        } finally {
            permits.release();
        }
    }

    @Override
    @PreDestroy
    public void close() {
        lifecycle.writeLock().lock();
        try {
            pool.shutdown();
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    static final class Failures {
        private Throwable first;

        void attempt(Runnable action) {
            try {
                action.run();
            } catch (RuntimeException failure) {
                add(failure);
            }
        }

        void add(Throwable failure) {
            if (first == null) {
                first = failure;
            } else if (first != failure) {
                if (failure instanceof Error || first instanceof DataIntegrityViolationException
                        && !(failure instanceof DataIntegrityViolationException)) {
                    failure.addSuppressed(first);
                    first = failure;
                } else {
                    first.addSuppressed(failure);
                }
            }
        }

        void propagate() {
            if (first instanceof Error fatal) {
                throw fatal;
            }
            if (first instanceof RuntimeException failure) {
                throw failure;
            }
            if (first != null) {
                throw new CompletionException(first);
            }
        }
    }
}
