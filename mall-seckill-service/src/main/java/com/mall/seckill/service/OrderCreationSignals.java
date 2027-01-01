package com.mall.seckill.service;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.message.SeckillOrderMessage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

@Component
@ConditionalOnProperty(name = "mall.seckill.result.await-creation", havingValue = "true")
public final class OrderCreationSignals {
    private static final String READ = "mall.seckill.creation.read";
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

    @Autowired
    public OrderCreationSignals(@Qualifier("applicationTaskExecutor") Executor reads, MeterRegistry registry,
                                @Value("${mall.seckill.result.extended-wait-percent:0}") int extendedPercent) {
        this(reads, registry, 512, 65L, extendedPercent);
    }

    public OrderCreationSignals(Executor reads, MeterRegistry registry) {
        this(reads, registry, 0);
    }

    OrderCreationSignals(Executor reads, MeterRegistry registry, int limit, long waitMillis) {
        this(reads, registry, limit, waitMillis, 0);
    }

    OrderCreationSignals(Executor reads, MeterRegistry registry, int limit, long waitMillis, int extendedPercent) {
        if (extendedPercent < 0 || extendedPercent > 100) {
            throw new IllegalArgumentException("Invalid order notification rollout");
        }
        this.extendedPercent = extendedPercent;
        int extendedLimit = limit / 4;
        extendedSlots = new Semaphore(extendedLimit);
        selected = registry.counter(READ + ".extended.selected");
        granted = registry.counter(READ + ".extended.granted");
        extendedTimeout = registry.counter(READ + ".extended.timeout");
        registry.gauge(READ + ".extended.percent", this, signals -> signals.extendedPercent);
        registry.gauge(READ + ".extended.waiting", extendedSlots, state -> extendedLimit - state.availablePermits());
        this.reads = reads;
        this.slots = new Semaphore(limit);
        this.waitMillis = waitMillis;
        direct = registry.counter(READ, "outcome", "direct");
        signalled = registry.counter(READ, "outcome", "signalled");
        timeout = registry.counter(READ, "outcome", "timeout");
        skipped = registry.counter(READ, "outcome", "skipped");
        registry.gauge(READ + ".waiting", slots, state -> limit - state.availablePermits());
    }

    public void afterCreation(List<SeckillOrderMessage> messages) {
        if (messages == null) {
            return;
        }
        for (var message : messages) {
            if (message == null || message.getActivityId() == null || message.getUserId() == null
                    || message.getOrderId() == null || message.getOrderId().isBlank() || message.getOrderId().length() > 64
                    || !Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(message.getStockBucket())) {
                continue;
            }
            Key key = new Key(message.getActivityId(), message.getUserId(), message.getOrderId());
            recent.put(key, true);
            var future = waiting.get(key);
            if (future != null) {
                future.complete(true);
            }
        }
    }

    long notificationBudget(boolean extended) {
        return extended ? Math.max(waitMillis, EXTENDED_WAIT_MS) : waitMillis;
    }

    static boolean extendedBuyer(long buyer, int percent) {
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
