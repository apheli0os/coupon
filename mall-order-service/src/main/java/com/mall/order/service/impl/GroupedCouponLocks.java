package com.mall.order.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.feign.CouponLockBatchReply;
import com.mall.order.service.OrderShardRouting;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.core.env.Environment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

final class GroupedCouponLocks {
    private static final int LIMIT = CouponLockBatchRequest.MAX_SIZE;
    private static final int QUEUE_LIMIT = 64;
    private static final int LINGER_MS = 2;
    private static final int WAIT_MS = 120;
    private static final String METRIC = "mall.order.coupon.grouped.lock.";
    private static final Pattern ORDER = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final BigDecimal MAX_AMOUNT = new BigDecimal("9999999999.99");

    private enum Turn { LEAD, SINGLE, LOCKED, UNKNOWN, CAPACITY, TIMEOUT, INELIGIBLE, INTERRUPTED }

    private record Identity(long buyer, String order, long coupon) { }

    private static final class Ticket {
        final long started = System.nanoTime();
        final long activity;
        final CouponLockRequest request;
        final Identity key;
        final CompletableFuture<Turn> turn = new CompletableFuture<>();
        CountDownLatch collecting;
        R<CouponLockResult> reply;

        Ticket(long activity, CouponLockRequest request) {
            this.activity = activity;
            this.request = request;
            key = new Identity(request.getUserId(), request.getOrderId(), request.getUserCouponId());
        }
    }

    private final CouponFeignClient client;
    private final boolean enabled;
    private final long waitNanos;
    private final ArrayDeque<Ticket> waiting = new ArrayDeque<>();
    private Ticket leader;
    private final Counter batches;
    private final Counter batchRows;
    private final Counter committedBatches;
    private final Counter batched;
    private final Counter singles;
    private final Counter fallback;
    private final Counter failures;
    private final Counter bypass;
    private final Counter filled;
    private final Counter deadline;
    private final EnumMap<Turn, Counter> exits = new EnumMap<>(Turn.class);
    private final Timer queue;

    GroupedCouponLocks(CouponFeignClient client, Environment environment, MeterRegistry meters) {
        this(client, environment, meters, WAIT_MS);
    }

    GroupedCouponLocks(CouponFeignClient client, Environment environment, MeterRegistry meters, long waitMillis) {
        this.client = client;
        enabled = environment.getProperty("mall.order.coupon.grouped-lock", Boolean.class, false);
        if (enabled && OrderShardRouting.sharded(environment)) {
            throw new IllegalArgumentException("Grouped coupon locks require a single order database");
        }
        waitNanos = TimeUnit.MILLISECONDS.toNanos(waitMillis);
        batches = counter(meters, "batches");
        batchRows = counter(meters, "batch.rows");
        committedBatches = counter(meters, "committed.batches");
        batched = counter(meters, "batched");
        singles = counter(meters, "singles");
        fallback = counter(meters, "fallback");
        failures = counter(meters, "failures");
        bypass = counter(meters, "bypass");
        filled = counter(meters, "collect.filled");
        deadline = counter(meters, "collect.deadline");
        queue = meters == null ? null : meters.timer(METRIC + "queue");
        if (meters != null) {
            meters.gauge(METRIC + "enabled", this, locks -> locks.enabled ? 1 : 0);
            meters.gauge(METRIC + "workers", this, locks -> locks.enabled ? 1 : 0);
            meters.gauge(METRIC + "batch.limit", this, locks -> LIMIT);
            meters.gauge(METRIC + "queue.limit", this, locks -> QUEUE_LIMIT);
            meters.gauge(METRIC + "wait.ms", this, locks -> TimeUnit.NANOSECONDS.toMillis(locks.waitNanos));
            meters.gauge(METRIC + "linger.ms", this, locks -> LINGER_MS);
            for (var reason : List.of(Turn.CAPACITY, Turn.TIMEOUT, Turn.INELIGIBLE, Turn.INTERRUPTED)) {
                exits.put(reason, meters.counter(METRIC + "queue.exit", "reason", reason.name().toLowerCase(Locale.ROOT)));
            }
        }
    }

    R<CouponLockResult> lock(Long activity, CouponLockRequest request) {
        if (!enabled) {
            return single(request);
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Grouped coupon lock inside a transaction");
        }
        if (activity == null || activity <= 0 || !eligible(request)) {
            return bypass(Turn.INELIGIBLE, request, System.nanoTime());
        }
        var ticket = new Ticket(activity, request);
        var turn = enqueue(ticket);
        if (turn == null) {
            turn = await(ticket);
        }
        if (turn == Turn.LEAD) {
            turn = lead(ticket);
        }
        return switch (turn) {
            case LOCKED -> ticket.reply;
            case SINGLE -> single(request);
            case CAPACITY, TIMEOUT, INELIGIBLE, INTERRUPTED -> bypass(turn, request, ticket.started);
            case UNKNOWN -> R.fail(ResultCode.SYSTEM_ERROR);
            default -> throw new IllegalStateException("Unresolved coupon lock");
        };
    }

    private static boolean eligible(CouponLockRequest request) {
        BigDecimal amount = request.getOrderAmount();
        return request.getUserId() != null && request.getUserId() > 0
                && request.getUserCouponId() != null && request.getUserCouponId() > 0
                && request.getOrderId() != null && ORDER.matcher(request.getOrderId()).matches()
                && (request.getMerchantId() == null || request.getMerchantId() > 0)
                && amount != null && amount.signum() > 0 && amount.compareTo(MAX_AMOUNT) <= 0
                && amount.stripTrailingZeros().scale() <= 2;
    }

    private R<CouponLockResult> single(CouponLockRequest request) {
        count(singles, 1);
        return client.lockCoupon(request);
    }

    private R<CouponLockResult> bypass(Turn reason, CouponLockRequest request, long started) {
        recordWait(started, System.nanoTime());
        count(bypass, 1);
        count(exits.get(reason), 1);
        if (reason == Turn.INTERRUPTED) {
            throw new IllegalStateException("Interrupted before coupon lock");
        }
        return single(request);
    }

    private synchronized Turn enqueue(Ticket ticket) {
        if (leader == null) {
            leader = ticket;
            ticket.collecting = new CountDownLatch(1);
            return Turn.LEAD;
        }
        if (leader.activity != ticket.activity) {
            return Turn.INELIGIBLE;
        }
        if (waiting.size() >= QUEUE_LIMIT) {
            return Turn.CAPACITY;
        }
        waiting.addLast(ticket);
        if (waiting.size() >= LIMIT - 1 && leader.collecting != null) {
            leader.collecting.countDown();
        }
        return null;
    }

    private Turn await(Ticket ticket) {
        try {
            return ticket.turn.get(waitNanos - (System.nanoTime() - ticket.started), TimeUnit.NANOSECONDS);
        } catch (TimeoutException | InterruptedException signal) {
            boolean interrupted = signal instanceof InterruptedException;
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            synchronized (this) {
                if (waiting.remove(ticket)) {
                    return interrupted ? Turn.INTERRUPTED : Turn.TIMEOUT;
                }
            }
            return ticket.turn.join();
        } catch (ExecutionException failure) {
            throw new IllegalStateException("Coupon lock result unavailable", failure.getCause());
        }
    }

    private Turn lead(Ticket ticket) {
        try {
            if (Thread.currentThread().isInterrupted()) {
                return Turn.INTERRUPTED;
            }
            if (ticket.collecting != null) {
                long left = TimeUnit.MILLISECONDS.toNanos(LINGER_MS) - (System.nanoTime() - ticket.started);
                boolean full = left > 0 && ticket.collecting.await(left, TimeUnit.NANOSECONDS);
                count(full ? filled : deadline, 1);
            }
            List<Ticket> group = take(ticket);
            long selected = System.nanoTime();
            for (var item : group) {
                recordWait(item.started, selected);
            }
            if (group.size() == 1) {
                ticket.reply = single(ticket.request);
                return Turn.LOCKED;
            }
            return dispatch(group);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Turn.INTERRUPTED;
        } finally {
            handoff();
        }
    }

    private synchronized List<Ticket> take(Ticket first) {
        var group = new ArrayList<Ticket>(LIMIT);
        group.add(first);
        if (waiting.isEmpty()) {
            return group;
        }
        var buyers = new HashSet<Long>();
        var coupons = new HashSet<Long>();
        var orders = new HashSet<String>();
        buyers.add(first.key.buyer());
        coupons.add(first.key.coupon());
        orders.add(first.key.order().toLowerCase(Locale.ROOT));
        var iterator = waiting.iterator();
        while (group.size() < LIMIT && iterator.hasNext()) {
            var item = iterator.next();
            if (System.nanoTime() - item.started >= waitNanos) {
                iterator.remove();
                item.turn.complete(Turn.TIMEOUT);
                continue;
            }
            var key = item.key;
            String order = key.order().toLowerCase(Locale.ROOT);
            if (buyers.contains(key.buyer()) || coupons.contains(key.coupon()) || orders.contains(order)) {
                continue;
            }
            buyers.add(key.buyer());
            coupons.add(key.coupon());
            orders.add(order);
            iterator.remove();
            group.add(item);
        }
        return group;
    }

    private Turn dispatch(List<Ticket> group) {
        Turn outcome = Turn.UNKNOWN;
        try {
            var request = new CouponLockBatchRequest(group.stream().map(t -> t.request).toList());
            count(batches, 1);
            count(batchRows, group.size());
            outcome = correlate(group, client.lockCouponBatch(request));
            return outcome;
        } catch (RuntimeException failure) {
            return Turn.UNKNOWN;
        } finally {
            if (outcome == Turn.LOCKED) {
                count(committedBatches, 1);
                count(batched, group.size());
            } else {
                count(outcome == Turn.SINGLE ? fallback : failures, group.size());
            }
            for (int i = 1; i < group.size(); i++) {
                group.get(i).turn.complete(outcome);
            }
        }
    }

    private static Turn correlate(List<Ticket> group, CouponLockBatchReply response) {
        if (response == null || !response.isSuccess()) {
            return Turn.UNKNOWN;
        }
        var data = response.data();
        var entries = data.entries();
        if (data.status() == CouponLockBatchResult.Status.RETRY_INDIVIDUALLY) {
            return entries != null && entries.isEmpty() ? Turn.SINGLE : Turn.UNKNOWN;
        }
        if (data.status() != CouponLockBatchResult.Status.LOCKED || entries == null || entries.size() != group.size()) {
            return Turn.UNKNOWN;
        }
        var results = new HashMap<Identity, CouponLockResult>();
        for (var entry : entries) {
            if (entry == null || entry.result() == null || !Long.valueOf(entry.userCouponId()).equals(entry.result().getUserCouponId())
                    || results.putIfAbsent(new Identity(entry.userId(), entry.orderId(), entry.userCouponId()), entry.result()) != null) {
                return Turn.UNKNOWN;
            }
        }
        for (var ticket : group) {
            if (!results.containsKey(ticket.key)) {
                return Turn.UNKNOWN;
            }
        }
        for (var ticket : group) {
            ticket.reply = R.ok(results.get(ticket.key));
        }
        return Turn.LOCKED;
    }

    private synchronized void handoff() {
        while ((leader = waiting.pollFirst()) != null) {
            if (System.nanoTime() - leader.started >= waitNanos) {
                leader.turn.complete(Turn.TIMEOUT);
                continue;
            }
            leader.turn.complete(Turn.LEAD);
            return;
        }
    }

    synchronized int queued() {
        return waiting.size();
    }

    private static Counter counter(MeterRegistry registry, String name) {
        return registry == null ? null : registry.counter(METRIC + name);
    }

    private void recordWait(long started, long selected) {
        if (queue != null) {
            try {
                queue.record(selected - started, TimeUnit.NANOSECONDS);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static void count(Counter counter, int value) {
        if (counter != null) {
            try {
                counter.increment(value);
            } catch (RuntimeException ignored) {
            }
        }
    }
}
