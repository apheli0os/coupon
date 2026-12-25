package com.mall.order.service;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

@Component
@ConditionalOnProperty(name = "mall.order.payment.await-posting", havingValue = "true")
public final class PostingReadSignals {
    private static final String READS = "mall.order.payment.receipt.read";
    private static final class Pending {
        final AtomicBoolean claimed = new AtomicBoolean();
        final CompletableFuture<Boolean> ready = new CompletableFuture<>();
    }

    private final Cache<Delivery, Pending> pending = Caffeine.newBuilder()
            .maximumSize(8192).expireAfterWrite(Duration.ofSeconds(1)).build();
    private final Semaphore capacity;
    private final Executor executor;
    private final long maxWaitMs;
    private final Counter direct;
    private final Counter notified;
    private final Counter expired;

    @Autowired
    public PostingReadSignals(@Qualifier("applicationTaskExecutor") Executor executor, MeterRegistry registry) {
        this(executor, registry, 512, 150L);
    }

    PostingReadSignals(Executor executor, MeterRegistry registry, int limit, long maxWaitMs) {
        this.executor = executor;
        this.maxWaitMs = maxWaitMs;
        capacity = new Semaphore(limit);
        direct = registry.counter(READS, "outcome", "direct");
        notified = registry.counter(READS, "outcome", "notified");
        expired = registry.counter(READS, "outcome", "timeout");
        registry.gauge(READS + ".waiting", capacity, slots -> limit - slots.availablePermits());
    }

    void track(Delivery key) {
        try {
            pending.get(key, ignored -> new Pending());
        } catch (RuntimeException ignored) {
        }
    }

    public void afterPosting(List<Delivery> batch) {
        for (Delivery key : batch) {
            try {
                var slot = pending.asMap().remove(key);
                if (slot != null) {
                    slot.ready.complete(true);
                }
            } catch (RuntimeException ignored) {
            }
        }
    }

    public <T> CompletionStage<T> read(Delivery key, Supplier<T> query) {
        Pending slot = pending.getIfPresent(key);
        if (slot == null || !capacity.tryAcquire()) {
            return immediate(query);
        }
        if (!slot.claimed.compareAndSet(false, true)) {
            capacity.release();
            return immediate(query);
        }
        try {
            var response = slot.ready.completeOnTimeout(false, maxWaitMs, TimeUnit.MILLISECONDS)
                    .thenApplyAsync(committed -> {
                        count(committed ? notified : expired);
                        return query.get();
                    }, executor);
            response.whenComplete((unused, error) -> {
                capacity.release();
                pending.asMap().remove(key, slot);
            });
            return response;
        } catch (RuntimeException rejected) {
            capacity.release();
            pending.asMap().remove(key, slot);
            throw rejected;
        }
    }

    private <T> CompletionStage<T> immediate(Supplier<T> query) {
        count(direct);
        return CompletableFuture.completedFuture(query.get());
    }

    private static void count(Counter counter) {
        try {
            counter.increment();
        } catch (RuntimeException ignored) {
        }
    }
}
