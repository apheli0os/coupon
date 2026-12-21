package com.mall.seckill.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class AdmissionPathMetrics {
    static final String NAME = "mall.seckill.admission.path";
    private static final Duration[] BUCKETS = {
        Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(5), Duration.ofMillis(10),
        Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250),
        Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(4),
        Duration.ofSeconds(8)
    };

    private final Timer legacyReceipts;
    private final Timer transactionBegin;
    private final Timer inventoryLock;
    private final Timer purchaseContext;
    private final Timer sqlWrites;
    private final Timer redisProjection;
    private final Timer transactionEnd;
    private final Timer inventoryHoldProxy;
    private final Timer queueWait;
    private final DistributionSummary batchSize;
    private final Counter queueFull;
    private final Counter queueTimeout;
    private final Counter replayFull;
    private final Counter replayTimeout;
    private final DistributionSummary replayBatch;

    public AdmissionPathMetrics(MeterRegistry registry) {
        legacyReceipts = timer(registry, "legacy_receipts");
        transactionBegin = timer(registry, "transaction_begin");
        inventoryLock = timer(registry, "inventory_lock");
        purchaseContext = timer(registry, "purchase_context");
        sqlWrites = timer(registry, "sql_writes");
        redisProjection = timer(registry, "redis_projection");
        transactionEnd = timer(registry, "transaction_end");
        inventoryHoldProxy = timer(registry, "inventory_hold_proxy");
        queueWait = Timer.builder("mall.seckill.admission.queue.wait").serviceLevelObjectives(BUCKETS).register(registry);
        batchSize = registry.summary("mall.seckill.admission.batch.size");
        queueFull = registry.counter("mall.seckill.admission.queue.overflow", "reason", "full");
        queueTimeout = registry.counter("mall.seckill.admission.queue.overflow", "reason", "timeout");
        replayFull = registry.counter("mall.seckill.admission.queue.overflow", "reason", "replay_full");
        replayTimeout = registry.counter("mall.seckill.admission.queue.overflow", "reason", "replay_timeout");
        replayBatch = registry.summary("mall.seckill.admission.replay.batch.size");
    }

    void overflow(boolean timedOut) {
        (timedOut ? queueTimeout : queueFull).increment();
    }

    void replayOverflow(boolean timedOut) {
        (timedOut ? replayTimeout : replayFull).increment();
    }

    void replayed(int size) {
        replayBatch.record(size);
    }

    private static Timer timer(MeterRegistry registry, String stage) {
        return Timer.builder(NAME).tag("stage", stage).serviceLevelObjectives(BUCKETS).register(registry);
    }

    Sample start() {
        return new Sample();
    }

    final class Sample {
        private final long started = System.nanoTime();
        private long legacyFinished;
        private long begun;
        private long locked;
        private long contextRead;
        private long writing;
        private long projecting;
        private long ready;

        void legacyRead() {
            legacyFinished = System.nanoTime();
        }

        void transactionBegun() {
            begun = System.nanoTime();
        }

        void inventoryLocked() {
            locked = System.nanoTime();
        }

        void contextRead() {
            contextRead = System.nanoTime();
        }

        void writing() {
            writing = System.nanoTime();
        }

        void projecting() {
            projecting = System.nanoTime();
        }

        void readyToCommit() {
            ready = System.nanoTime();
        }

        void recordBatchCommit(List<Long> winnerStarts) {
            if (ready == 0) {
                return;
            }
            long finished = System.nanoTime();
            legacyReceipts.record(legacyFinished - started, TimeUnit.NANOSECONDS);
            transactionBegin.record(begun - legacyFinished, TimeUnit.NANOSECONDS);
            inventoryLock.record(locked - begun, TimeUnit.NANOSECONDS);
            purchaseContext.record(contextRead - locked, TimeUnit.NANOSECONDS);
            sqlWrites.record(projecting - writing, TimeUnit.NANOSECONDS);
            redisProjection.record(ready - projecting, TimeUnit.NANOSECONDS);
            transactionEnd.record(finished - ready, TimeUnit.NANOSECONDS);
            inventoryHoldProxy.record(finished - locked, TimeUnit.NANOSECONDS);
            winnerStarts.forEach(winnerStarted -> queueWait.record(started - winnerStarted, TimeUnit.NANOSECONDS));
            batchSize.record(winnerStarts.size());
        }
    }
}
