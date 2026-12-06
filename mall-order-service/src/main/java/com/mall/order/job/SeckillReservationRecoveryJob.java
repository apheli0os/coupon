package com.mall.order.job;

import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.ReleasedReservation;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.service.OrderService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class SeckillReservationRecoveryJob {

    private static final int ORDER_PAGE_SIZE = 64;
    private static final int ACTIVITY_PAGES_PER_RUN = 8;
    private static final int BACKLOG_ACTIVITIES = 128;
    private static final long WORK_BUDGET_NANOS = Duration.ofMillis(200).toNanos();
    private static final long BUSY_PAUSE_MILLIS = 25;

    private final SeckillRecoveryDiscovery discovery;
    private final SeckillReservationStore reservations;
    private final OrderService orderService;
    private final ReleasedReservationMapper receipts;
    private final Timer sweep;
    private final Counter attempted;
    private final Counter archived;
    private final Counter resumed;
    private final Counter saturated;
    private final Counter quarantined;
    private final Counter failures;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "seckill-reservation-recovery");
        thread.setDaemon(true);
        return thread;
    });
    private final Set<Long> backlog = new LinkedHashSet<>();

    @Value("${mall.order.reservation-scan-ms:250}")
    private long idlePauseMillis;
    @Value("${mall.order.reservation-scan-initial-ms:1000}")
    private long initialDelayMillis;
    private Iterator<Long> discovered = Collections.emptyIterator();
    private boolean discoveryFirst = true;

    SeckillReservationRecoveryJob(SeckillRecoveryDiscovery discovery, SeckillReservationStore reservations,
                                  OrderService orderService, ReleasedReservationMapper receipts, MeterRegistry registry) {
        this.discovery = discovery;
        this.reservations = reservations;
        this.orderService = orderService;
        this.receipts = receipts;
        sweep = registry.timer("mall.order.seckill.recovery.sweep");
        attempted = registry.counter("mall.order.seckill.recovery.attempted");
        archived = registry.counter("mall.order.seckill.recovery.archived");
        resumed = registry.counter("mall.order.seckill.recovery.resumed");
        saturated = registry.counter("mall.order.seckill.recovery.saturated");
        quarantined = registry.counter("mall.order.seckill.recovery.quarantined");
        failures = registry.counter("mall.order.seckill.recovery.failures");
    }

    @PostConstruct
    synchronized void start() {
        scheduler.schedule(this::scheduledRecovery, initialDelayMillis, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    synchronized void stop() {
        scheduler.shutdownNow();
    }

    private void scheduledRecovery() {
        boolean busy = false;
        try {
            busy = Boolean.TRUE.equals(sweep.record(this::recoverPage));
        } catch (RuntimeException e) {
            recordFailure("sweep", null, null, e);
        }
        scheduleNext(busy);
    }

    private synchronized void scheduleNext(boolean busy) {
        if (!scheduler.isShutdown()) {
            long pause = busy ? BUSY_PAUSE_MILLIS : idlePauseMillis;
            scheduler.schedule(this::scheduledRecovery, Math.max(1, pause), TimeUnit.MILLISECONDS);
        }
    }

    public void recoverDueReservations() {
        sweep.record(this::recoverPage);
    }

    private synchronized boolean recoverPage() {
        long started = System.nanoTime();
        Set<Long> visited = new LinkedHashSet<>();
        boolean fetchedPage = false;
        boolean preferDiscovery = discoveryFirst;
        discoveryFirst = !discoveryFirst;
        while (visited.size() < ACTIVITY_PAGES_PER_RUN && withinBudget(started)) {
            Long activityId = preferDiscovery ? null : nextBacklog(visited);
            if (activityId == null && !discovered.hasNext() && !fetchedPage) {
                discover();
                fetchedPage = true;
                if (!withinBudget(started)) {
                    break;
                }
            }
            if (activityId == null) {
                activityId = nextDiscovered(visited);
            }
            if (activityId == null && preferDiscovery) {
                activityId = nextBacklog(visited);
            }
            if (activityId == null) {
                break;
            }
            preferDiscovery = !preferDiscovery;
            visited.add(activityId);
            backlog.remove(activityId);
            recoverActivity(activityId);
        }
        boolean busy = !backlog.isEmpty() || discovered.hasNext()
                || visited.size() == ACTIVITY_PAGES_PER_RUN || !withinBudget(started);
        if (busy) {
            saturated.increment();
        }
        return busy;
    }

    private void discover() {
        try {
            discovered = discovery.nextPage().iterator();
        } catch (RuntimeException e) {
            recordFailure("discovery", null, null, e);
        }
    }

    private Long nextDiscovered(Set<Long> visited) {
        while (discovered.hasNext()) {
            long activityId = discovered.next();
            if (!visited.contains(activityId)) {
                return activityId;
            }
        }
        return null;
    }

    private Long nextBacklog(Set<Long> visited) {
        for (long activityId : backlog) {
            if (!visited.contains(activityId)) {
                return activityId;
            }
        }
        return null;
    }

    private void recoverActivity(long activityId) {
        try {
            var batch = reservations.claimDueBatch(activityId, ORDER_PAGE_SIZE);
            if (batch.orderIds().isEmpty()) {
                return;
            }
            if (batch.orderIds().size() == ORDER_PAGE_SIZE && backlog.size() < BACKLOG_ACTIVITIES) {
                backlog.add(activityId);
            }
            attempted.increment(batch.orderIds().size());
            var result = reservations.resolveBatch(batch);
            result.quarantined().forEach(item -> {
                quarantined.increment();
                log.error("Seckill reservation quarantined activityId={} orderId={} reason={}",
                        activityId, item.orderId(), item.reason());
            });
            resume(activityId, result.resumed());
            archive(activityId, result.released());
        } catch (RuntimeException e) {
            recordFailure("activity", activityId, null, e);
        }
    }

    private void archive(long activityId, List<ReleasedReservation> released) {
        if (released.isEmpty()) {
            return;
        }
        List<ReleasedReservation> saved = released;
        try {
            receipts.archiveBatch(released);
        } catch (RuntimeException e) {
            recordFailure("archive-batch", activityId, null, e);
            saved = new ArrayList<>();
            for (ReleasedReservation receipt : released) {
                try {
                    receipts.archive(receipt);
                    saved.add(receipt);
                } catch (RuntimeException failure) {
                    recordFailure("archive", activityId, receipt.orderId(), failure);
                }
            }
        }
        if (!saved.isEmpty()) {
            archived.increment(saved.size());
            reservations.markArchivedBatch(activityId, saved);
        }
    }

    private void resume(long activityId, List<SeckillOrderMessage> messages) {
        if (messages.isEmpty()) {
            return;
        }
        try {
            orderService.createSeckillOrders(messages);
            resumed.increment(messages.size());
        } catch (RuntimeException e) {
            recordFailure("resume-batch", activityId, null, e);
            for (SeckillOrderMessage message : messages) {
                try {
                    orderService.createSeckillOrder(message);
                    resumed.increment();
                } catch (RuntimeException failure) {
                    recordFailure("resume", activityId, message.getOrderId(), failure);
                }
            }
        }
    }

    private static boolean withinBudget(long started) {
        return System.nanoTime() - started < WORK_BUDGET_NANOS;
    }

    private void recordFailure(String phase, Long activityId, String orderId, RuntimeException e) {
        failures.increment();
        log.warn("Seckill reservation recovery failed phase={} activityId={} orderId={}", phase, activityId, orderId, e);
    }
}
