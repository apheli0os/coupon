package com.mall.common.seckill;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

public class CommittedOrderReads {
    private static final long EXTENDED_WAIT_MS = 200L;
    private static final Duration RECENT_TTL = Duration.ofSeconds(5);
    private final Cache<Key, Boolean> recent = Caffeine.newBuilder()
            .maximumSize(8192).expireAfterWrite(RECENT_TTL).build();
    private final ConcurrentHashMap<Key, CompletableFuture<Boolean>> waiting = new ConcurrentHashMap<>();
    private final Semaphore slots;
    private final Semaphore extendedSlots;
    private final int extendedPercent;
    private final Counter selected;
    private final Counter granted;
    private final Counter extendedTimeout;
    private final Executor reads;
    private final long waitMillis;
    private final Counter direct;
    private final Counter signalled;
    private final Counter timeout;
    private final Counter skipped;

    private record Key(long activity, long buyer, String order) { }

    protected CommittedOrderReads(Executor reads, MeterRegistry registry, int limit, long waitMillis,
                                  int extendedPercent, String metric) {
        if (extendedPercent < 0 || extendedPercent > 100) {
            throw new IllegalArgumentException("Invalid order notification rollout");
        }
        this.extendedPercent = extendedPercent;
        int extendedLimit = limit / 4;
        extendedSlots = new Semaphore(extendedLimit);
        selected = registry.counter(metric + ".extended.selected");
        granted = registry.counter(metric + ".extended.granted");
        extendedTimeout = registry.counter(metric + ".extended.timeout");
        registry.gauge(metric + ".extended.percent", this, signals -> signals.extendedPercent);
        registry.gauge(metric + ".extended.waiting", extendedSlots, state -> extendedLimit - state.availablePermits());
        this.reads = reads;
        this.slots = new Semaphore(limit);
        this.waitMillis = waitMillis;
        direct = registry.counter(metric, "outcome", "direct");
        signalled = registry.counter(metric, "outcome", "signalled");
        timeout = registry.counter(metric, "outcome", "timeout");
        skipped = registry.counter(metric, "outcome", "skipped");
        registry.gauge(metric + ".waiting", slots, state -> limit - state.availablePermits());
    }

    public final void committed(long activity, long buyer, String order) {
        var key = new Key(activity, buyer, order);
        recent.put(key, true);
        var future = waiting.get(key);
        if (future != null) {
            future.complete(true);
        }
    }

    public long notificationBudget(boolean extended) {
        return extended ? Math.max(waitMillis, EXTENDED_WAIT_MS) : waitMillis;
    }

    public static boolean extendedBuyer(long buyer, int percent) {
        return buyer > 0 && Math.floorMod(buyer, 1000) * 137 % 1000 < 10 * percent;
    }

    public <T> CompletionStage<T> read(long activity, long buyer, String order, Supplier<T> query) {
        var key = new Key(activity, buyer, order);
        boolean candidate = extendedBuyer(buyer, extendedPercent);
        if (candidate) {
            selected.increment();
        }
        if (recent.getIfPresent(key) != null) {
            return immediate(query, direct);
        }
        if (!slots.tryAcquire()) {
            return immediate(query, skipped);
        }
        var ready = new CompletableFuture<Boolean>();
        if (waiting.putIfAbsent(key, ready) != null) {
            slots.release();
            return immediate(query, skipped);
        }
        var slotHeld = new AtomicBoolean(true);
        if (recent.getIfPresent(key) != null || ready.isDone()) {
            waiting.remove(key, ready);
            releaseSlot(slotHeld);
            return immediate(query, direct);
        }
        boolean extended = candidate && extendedSlots.tryAcquire();
        var extendedHeld = new AtomicBoolean(extended);
        Runnable releaseWait = () -> {
            waiting.remove(key, ready);
            if (extendedHeld.compareAndSet(true, false)) {
                extendedSlots.release();
            }
        };
        Runnable releaseAll = () -> {
            releaseWait.run();
            releaseSlot(slotHeld);
        };
        try {
            if (extended) {
                granted.increment();
            }
            long budget = notificationBudget(extended);
            var response = ready.completeOnTimeout(false, budget, TimeUnit.MILLISECONDS)
                    .whenComplete((found, failure) -> releaseWait.run())
                    .thenApplyAsync(found -> {
                        (found ? signalled : timeout).increment();
                        if (extended && !found) {
                            extendedTimeout.increment();
                        }
                        return query.get();
                    }, reads);
            response.whenComplete((value, failure) -> {
                releaseAll.run();
                if (!ready.isDone()) {
                    ready.cancel(false);
                }
            });
            return response;
        } catch (RuntimeException rejected) {
            releaseAll.run();
            ready.cancel(false);
            throw rejected;
        }
    }

    private void releaseSlot(AtomicBoolean held) {
        if (held.compareAndSet(true, false)) {
            slots.release();
        }
    }

    private static <T> CompletionStage<T> immediate(Supplier<T> query, Counter count) {
        count.increment();
        return CompletableFuture.completedFuture(query.get());
    }
}
