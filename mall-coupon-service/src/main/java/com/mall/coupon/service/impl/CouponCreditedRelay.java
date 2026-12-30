package com.mall.coupon.service.impl;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.CouponCreditedEvent;
import com.mall.coupon.mapper.CouponCreditedEventMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@Slf4j
@ConditionalOnProperty(name = "mall.coupon.issue.credited-events.enabled", havingValue = "true")
final class CouponCreditedRelay implements AutoCloseable {
    private static final int PAGE_LIMIT = 256;
    private static final int MAX_PAGES = 8;
    private static final long SEND_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(10);
    private final CouponCreditedEventMapper events;
    private final CouponIssueTransactions transactions;
    private final KafkaTemplate<String, Object> kafka;
    private final Counter leased;
    private final Counter sent;
    private final Counter retried;
    private final Counter leaseLost;
    private final Counter pollErrors;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(
            task -> new Thread(task, "coupon-credited-relay"));

    CouponCreditedRelay(CouponCreditedEventMapper events, CouponIssueTransactions transactions,
                        KafkaTemplate<String, Object> kafka, MeterRegistry meters) {
        this.events = events;
        this.transactions = transactions;
        this.kafka = kafka;
        leased = outcome(meters, "leased");
        sent = outcome(meters, "sent");
        retried = outcome(meters, "retry");
        leaseLost = outcome(meters, "lease_lost");
        pollErrors = outcome(meters, "poll_error");
    }

    private static Counter outcome(MeterRegistry meters, String outcome) {
        return meters.counter("mall.coupon.issue.credited.events", "outcome", outcome);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        worker.execute(() -> {
            while (!worker.isShutdown() && !Thread.currentThread().isInterrupted()) {
                if (!publishDue()) {
                    try {
                        TimeUnit.MILLISECONDS.sleep(250);
                    } catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        });
    }

    @Override
    @PreDestroy
    public void close() {
        worker.shutdownNow();
    }

    boolean publishDue() {
        try {
            for (int page = 0; page < MAX_PAGES && !Thread.currentThread().isInterrupted(); page++) {
                String token = UUID.randomUUID().toString();
                var ids = transactions.commit(() -> lease(token));
                if (ids.isEmpty()) {
                    return false;
                }
                leased.increment(ids.size());
                if (!publish(token, ids) || ids.size() < PAGE_LIMIT) {
                    return false;
                }
            }
            return !Thread.currentThread().isInterrupted();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException failure) {
            pollErrors.increment();
            log.warn("Coupon credited relay poll failed", failure);
        }
        return false;
    }

    private List<Long> lease(String token) {
        var ids = events.due(PAGE_LIMIT);
        if (!ids.isEmpty() && events.lease(token, ids) != ids.size()) {
            throw new DataIntegrityViolationException("Incomplete coupon credited event lease");
        }
        return ids;
    }

    private boolean publish(String token, List<Long> ids) throws InterruptedException {
        long deadline = System.nanoTime() + SEND_BUDGET_NANOS;
        Map<Long, CompletableFuture<Boolean>> pending = new LinkedHashMap<>();
        var retry = new ArrayList<Long>();
        for (long id : ids) {
            if (deadline - System.nanoTime() <= 0) {
                retry.add(id);
            } else {
                pending.put(id, send(id));
            }
        }
        await(pending, deadline);
        var acknowledged = new ArrayList<Long>();
        pending.forEach((id, result) -> (result.getNow(false) ? acknowledged : retry).add(id));
        if (!acknowledged.isEmpty()) {
            int updated = events.markSent(token, acknowledged);
            sent.increment(updated);
            leaseLost.increment(acknowledged.size() - updated);
        }
        if (!retry.isEmpty()) {
            int updated = events.retry(token, retry);
            retried.increment(updated);
            leaseLost.increment(retry.size() - updated);
        }
        return retry.isEmpty();
    }

    private static void await(Map<Long, CompletableFuture<Boolean>> pending, long deadline) throws InterruptedException {
        var completed = CompletableFuture.allOf(pending.values().toArray(CompletableFuture<?>[]::new));
        try {
            completed.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timedOut) {
            return;
        } catch (ExecutionException failed) {
            throw new IllegalStateException("Could not observe coupon credited event outcomes", failed.getCause());
        }
    }

    private CompletableFuture<Boolean> send(long id) {
        try {
            return kafka.send(CommonConstant.MQ_TOPIC_COUPON_CREDITED, Long.toString(id), new CouponCreditedEvent(id))
                    .handle((acknowledgement, failure) -> failure == null
                            && acknowledgement != null && acknowledgement.getRecordMetadata().hasOffset());
        } catch (RuntimeException failure) {
            return CompletableFuture.completedFuture(false);
        }
    }
}
