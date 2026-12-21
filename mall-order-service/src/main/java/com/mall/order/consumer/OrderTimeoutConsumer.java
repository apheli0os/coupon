package com.mall.order.consumer;

import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.domain.dto.OrderSweepPage;
import com.mall.order.domain.dto.OrderSweepPage.Key;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

@Slf4j
@Component
public class OrderTimeoutConsumer implements SchedulingConfigurer {

    private static final int BATCH_SIZE = 100;
    private static final int MAX_LOOPS_PER_TICK = 20;

    private final RedissonClient redissonClient;
    private final Sweep expiry;
    private final Sweep restore;
    private final long idleMs;
    private final long busyMs;
    private volatile boolean continuing;

    public OrderTimeoutConsumer(OrderService orders, RedissonClient redissonClient, MeterRegistry metrics,
            @Value("${mall.order.timeout-scan-ms:30000}") Duration idle,
            @Value("${mall.order.timeout-catchup-ms:250}") Duration busy) {
        this.redissonClient = redissonClient;
        expiry = new Sweep("expiry", orders::expiredUnpaidPage, orders::cancelExpired, orders::cancelExpiredBatch, metrics);
        restore = new Sweep("restore", orders::pendingStockRestorePage, orders::restoreStockForCancelledOrder,
                orders::restoreCancelledBatch, metrics);
        idleMs = Math.max(1L, idle.toMillis());
        busyMs = Math.min(idleMs, Math.max(1L, busy.toMillis()));
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar tasks) {
        tasks.addTriggerTask(this::scanTimeoutOrders, context -> {
            var previous = context.lastCompletion();
            return previous == null ? context.getClock().instant().plusSeconds(30)
                    : previous.plusMillis(continuing ? busyMs : idleMs);
        });
    }

    public void scanTimeoutOrders() {
        continuing = false;
        RLock lock = redissonClient.getLock(RedisKey.orderTimeoutJobLock());
        boolean locked = false;
        try {
            locked = lock.tryLock(0, TimeUnit.SECONDS);
            if (!locked) {
                return;
            }
            boolean moreExpired = expiry.run();
            boolean moreRestores = restore.run();
            continuing = moreExpired || moreRestores;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private static final class Sweep {
        private record Scope(long activity, boolean redis) { }
        private record Identity(Long activity, String order) { }

        private final String stage;
        private final Function<OrderSweepPage, List<SeckillOrder>> find;
        private final Consumer<SeckillOrder> apply;
        private final BiConsumer<Long, List<SeckillOrder>> applyBatch;
        private final Timer duration;
        private final Counter attempted;
        private final Counter failed;
        private final Counter saturated;
        private OrderSweepPage page = OrderSweepPage.first(BATCH_SIZE);

        Sweep(String stage, Function<OrderSweepPage, List<SeckillOrder>> find, Consumer<SeckillOrder> apply,
                BiConsumer<Long, List<SeckillOrder>> applyBatch, MeterRegistry registry) {
            this.stage = stage;
            this.find = find;
            this.apply = apply;
            this.applyBatch = applyBatch;
            duration = registry.timer("mall.order.sweep.duration", "stage", stage);
            attempted = registry.counter("mall.order.sweep.attempted", "stage", stage);
            failed = registry.counter("mall.order.sweep.failed", "stage", stage);
            saturated = registry.counter("mall.order.sweep.saturated", "stage", stage);
        }

        boolean run() {
            try {
                return Boolean.TRUE.equals(duration.record(this::drain));
            } catch (RuntimeException failure) {
                failed.increment();
                log.error("Order sweep query failed stage={}", stage, failure);
                return false;
            }
        }

        private boolean drain() {
            for (int round = 0; round < MAX_LOOPS_PER_TICK; round++) {
                var rows = find.apply(page);
                Key through = page.through();
                if (through == null && rows.size() == BATCH_SIZE) {
                    var end = find.apply(OrderSweepPage.last());
                    through = end.isEmpty() ? null : Key.of(end.get(0));
                }
                attempted.increment(rows.size());
                applyPage(rows);
                if (rows.size() < BATCH_SIZE || through == null) {
                    page = OrderSweepPage.first(BATCH_SIZE);
                    return hasNewerOrders(through);
                }
                var after = Key.of(rows.get(rows.size() - 1));
                if (after.equals(through)) {
                    page = OrderSweepPage.first(BATCH_SIZE);
                    return hasNewerOrders(through);
                }
                page = new OrderSweepPage(after, through, BATCH_SIZE, false);
            }
            saturated.increment();
            return true;
        }

        private boolean hasNewerOrders(Key through) {
            return through != null && !find.apply(new OrderSweepPage(through, null, 1, false)).isEmpty();
        }

        private void applyPage(List<SeckillOrder> rows) {
            var seen = new HashSet<Identity>();
            var conflicts = new HashSet<Identity>();
            for (var row : rows) {
                var key = new Identity(row.getActivityId(), row.getOrderId());
                if (!seen.add(key)) {
                    conflicts.add(key);
                }
            }
            if (!conflicts.isEmpty()) {
                log.error("Ambiguous stock return identities stage={} orders={}", stage, conflicts);
            }
            var groups = new LinkedHashMap<Scope, List<SeckillOrder>>();
            for (var row : rows) {
                if (!conflicts.isEmpty() && conflicts.contains(new Identity(row.getActivityId(), row.getOrderId()))) {
                    failed.increment();
                    continue;
                }
                Integer bucket = row.getStockBucket();
                if (row.getActivityId() != null && bucket != null && bucket >= SeckillOrderMessage.DURABLE_STOCK_BUCKET
                        && bucket < RedisKey.SECKILL_STOCK_BUCKETS) {
                    var scope = new Scope(row.getActivityId(), bucket >= 0);
                    groups.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(row);
                } else {
                    applySingle(row);
                }
            }
            groups.forEach((scope, batch) -> {
                if (batch.size() == 1) {
                    applySingle(batch.get(0));
                    return;
                }
                try {
                    applyBatch.accept(scope.activity(), batch);
                } catch (org.springframework.dao.DataIntegrityViolationException invalidRow) {
                    batch.forEach(this::applySingle);
                } catch (RuntimeException failure) {
                    failed.increment();
                    log.error("Batch sweep failed stage={} activityId={} count={}", stage, scope.activity(), batch.size(), failure);
                }
            });
        }

        private void applySingle(SeckillOrder row) {
            try {
                apply.accept(row);
            } catch (RuntimeException failure) {
                failed.increment();
                log.error("Order sweep failed stage={} orderId={}", stage, row.getOrderId(), failure);
            }
        }
    }
}
