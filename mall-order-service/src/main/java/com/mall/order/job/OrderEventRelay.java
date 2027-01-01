package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.EventAck;
import com.mall.order.service.OrderShardRouting;
import com.mall.order.service.OrderDbCategory;
import com.mall.order.service.OrderDbContext;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
@Component
public final class OrderEventRelay implements DisposableBean {

    private final SeckillOrderMapper orders;
    private final KafkaTemplate<String, Object> kafka;
    private final TransactionOperations transactions;
    private final int pageSize;
    private final int maxRounds;
    private final boolean skipLocked;
    private final long wakeDelayMs;
    private volatile boolean combinedAck;
    private final LongAdder mixedRounds = new LongAdder();
    private final LongAdder mixedGroups = new LongAdder();
    private final LongAdder mixedRows = new LongAdder();
    private final LongAdder ackBatches = new LongAdder();
    private final LongAdder ackRows = new LongAdder();
    private final Map<Integer, Cursor> cursors = new HashMap<>();
    private final Set<Integer> blockedSweeps = new HashSet<>();
    private final AtomicBoolean wakeScheduled = new AtomicBoolean();
    private volatile OrderDbContext dbContext;
    private final ScheduledExecutorService wakeExecutor;

    private static ScheduledExecutorService defaultWakeExecutor() {
        return Executors.newSingleThreadScheduledExecutor(task -> {
            Thread worker = new Thread(task, "order-event-relay-wake");
            worker.setDaemon(true);
            return worker;
        });
    }

    public OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                           int pageSize, int maxRounds) {
        this(orders, kafka, TransactionOperations.withoutTransaction(), pageSize, maxRounds, false, 0L, defaultWakeExecutor());
    }

    public OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                           TransactionOperations transactions, int pageSize, int maxRounds) {
        this(orders, kafka, transactions, pageSize, maxRounds, true, 0L, defaultWakeExecutor());
    }

    @Autowired
    public OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                           TransactionOperations transactions,
                           @Value("${mall.order.outbox-page-size:512}") int pageSize,
                           @Value("${mall.order.outbox-max-rounds:32}") int maxRounds,
                           @Value("${mall.order.outbox-wake-delay-ms:0}") long wakeDelayMs) {
        this(orders, kafka, transactions, pageSize, maxRounds, true, wakeDelayMs, defaultWakeExecutor());
    }

    OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                    TransactionOperations transactions, int pageSize, int maxRounds, boolean skipLocked) {
        this(orders, kafka, transactions, pageSize, maxRounds, skipLocked, 0L, defaultWakeExecutor());
    }

    OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                    TransactionOperations transactions, int pageSize, int maxRounds,
                    boolean skipLocked, long wakeDelayMs, ScheduledExecutorService wakeExecutor) {
        if (pageSize < 1 || maxRounds < 1) {
            throw new IllegalArgumentException("Outbox page size and max rounds must be positive");
        }
        if (wakeDelayMs < 0) {
            throw new IllegalArgumentException("Outbox wake delay must be non-negative");
        }
        this.orders = orders;
        this.kafka = kafka;
        this.transactions = transactions;
        this.pageSize = pageSize;
        this.maxRounds = maxRounds;
        this.skipLocked = skipLocked;
        this.wakeDelayMs = wakeDelayMs;
        this.wakeExecutor = wakeExecutor;
    }

    private record Cursor(String after, String through) { }

    private record PendingDispatch(int flags, Event event, int expected, List<CompletableFuture<SeckillOrder>> sends) { }

    private record PendingAck(int flags, int flag, List<SeckillOrder> rows) { }

    private enum Event {
        CREATED(1, CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED),
        PAID(2, CommonConstant.MQ_TOPIC_ORDER_PAID),
        CANCELLED(4, CommonConstant.MQ_TOPIC_SECKILL_CANCEL);

        final int flag;
        final String topic;

        Event(int flag, String topic) {
            this.flag = flag;
            this.topic = topic;
        }
    }

    @Autowired(required = false)
    void configureDbContext(OrderDbContext dbContext) {
        this.dbContext = dbContext;
    }

    @Autowired
    void configureAcknowledgments(Environment environment) {
        combinedAck = skipLocked && !OrderShardRouting.sharded(environment)
                && environment.getProperty("mall.order.outbox-combined-ack", Boolean.class, false);
    }

    @Autowired(required = false)
    void bindMeters(MeterRegistry registry) {
        if (registry != null) {
            registry.gauge("mall.order.outbox.wake_delay_ms", this, relay -> relay.wakeDelayMs);
            registry.gauge("mall.order.outbox.combined.enabled", this, relay -> relay.combinedAck ? 1 : 0);
            FunctionCounter.builder("mall.order.outbox.combined.rounds", mixedRounds, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.combined.groups", mixedGroups, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.combined.rows", mixedRows, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.ack.batches", ackBatches, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.ack.rows", ackRows, LongAdder::sum).register(registry);
        }
    }

    public void wake() {
        if (!wakeExecutor.isShutdown() && wakeScheduled.compareAndSet(false, true)) {
            Runnable task = () -> {
                wakeScheduled.set(false);
                try {
                    publishPending();
                } catch (RuntimeException failure) {
                    log.warn("Order event relay wake sweep failed", failure);
                } catch (Error error) {
                    log.error("Order event relay wake sweep aborted", error);
                    throw error;
                }
            };
            boolean submitted = false;
            try {
                if (wakeDelayMs > 0) {
                    wakeExecutor.schedule(task, wakeDelayMs, TimeUnit.MILLISECONDS);
                } else {
                    wakeExecutor.execute(task);
                }
                submitted = true;
            } catch (RuntimeException rejected) {
                log.debug("Order event relay wake rejected", rejected);
            } finally {
                if (!submitted) {
                    wakeScheduled.set(false);
                }
            }
        }
    }

    @Override
    public void destroy() {
        wakeExecutor.shutdownNow();
        wakeScheduled.set(false);
    }

    @Scheduled(fixedDelayString = "${mall.order.outbox-poll-ms:100}")
    public void poll() {
        if (wakeDelayMs > 0 && wakeScheduled.get() && !wakeExecutor.isShutdown()) {
            return;
        }
        publishPending();
    }

    public synchronized void publishPending() {
        OrderDbContext context = dbContext;
        if (context != null) {
            context.run(OrderDbCategory.OUTBOX, this::publishPendingBody);
            return;
        }
        publishPendingBody();
    }

    private void publishPendingBody() {
        List<Integer> scanning = List.of(1, 2, 3, 4, 5);
        if (cursors.isEmpty() && blockedSweeps.isEmpty()) {
            List<SeckillOrder> window = orders.pendingEventWindow(pageSize);
            if (window.isEmpty()) {
                return;
            }
            if (window.size() < pageSize) {
                var byFlag = new HashMap<Integer, List<SeckillOrder>>();
                for (var row : window) {
                    byFlag.computeIfAbsent(row.getEventFlags(), ignored -> new ArrayList<>()).add(row);
                }
                publishRound(scanning, byFlag);
                return;
            }
        }
        for (int round = 0; round < maxRounds && !scanning.isEmpty(); round++) {
            scanning = publishRound(scanning, Map.of());
        }
    }

    private List<Integer> publishRound(List<Integer> scanning, Map<Integer, List<SeckillOrder>> window) {
        var pageSizes = new HashMap<Integer, Integer>(scanning.size());
        var dispatches = new ArrayList<PendingDispatch>();
        for (int flags : scanning) {
            var rows = window.isEmpty() ? nextPage(flags) : window.getOrDefault(flags, List.of());
            pageSizes.put(flags, rows.size());
            if (rows.isEmpty()) {
                continue;
            }
            for (Event event : Event.values()) {
                if ((flags & event.flag) != 0) {
                    dispatches.add(new PendingDispatch(flags, event, rows.size(), dispatch(rows, event)));
                }
            }
        }
        var acknowledgments = new ArrayList<PendingAck>(dispatches.size());
        for (var item : dispatches) {
            var acknowledged = item.sends().stream().map(CompletableFuture::join).filter(java.util.Objects::nonNull).toList();
            if (!acknowledged.isEmpty()) {
                acknowledgments.add(new PendingAck(item.flags(), item.event().flag, acknowledged));
            }
            if (acknowledged.size() != item.expected()) {
                blockedSweeps.add(item.flags());
            }
        }
        if (combinedAck && canCombine(acknowledgments)) {
            acknowledgeTogether(acknowledgments);
        } else if (!acknowledgments.isEmpty()) {
            Integer written = transactions.execute(status -> {
                int updated = 0;
                for (var ack : acknowledgments) {
                    List<SeckillOrder> target = skipLocked
                            ? orders.lockAcknowledgeableEvents(ack.flag(), ack.rows())
                            : ack.rows();
                    if (target != null && !target.isEmpty()) {
                        int rows = orders.acknowledgeEvents(ack.flag(), target);
                        if (rows > 0) {
                            updated += rows;
                        }
                    }
                    if (target == null || target.size() < ack.rows().size()) {
                        blockedSweeps.add(ack.flags());
                    }
                }
                return updated;
            });
            if (written != null && written > 0) {
                ackBatches.increment();
                ackRows.add(written);
            }
        }
        var next = new ArrayList<Integer>(scanning.size());
        for (int flags : scanning) {
            boolean blockedWrap = !cursors.containsKey(flags) && blockedSweeps.remove(flags);
            if (pageSizes.getOrDefault(flags, 0) == pageSize && !blockedWrap) {
                next.add(flags);
            }
        }
        return next;
    }

    private record Owner(String orderId, long userId) { }

    private static boolean canCombine(List<PendingAck> groups) {
        if (groups.size() < 2) {
            return false;
        }
        int count = 0;
        for (var group : groups) {
            for (var row : group.rows()) {
                if (++count > 64 || row.getUserId() == null || row.getUserId() <= 0
                        || row.getOrderId() == null || row.getOrderId().isBlank()) {
                    return false;
                }
            }
        }
        return true;
    }

    private void acknowledgeTogether(List<PendingAck> groups) {
        var confirmed = new HashMap<Owner, Integer>();
        for (var group : groups) {
            for (var order : group.rows()) {
                var owner = new Owner(order.getOrderId(), order.getUserId());
                confirmed.merge(owner, group.flag(), (a, b) -> a | b);
            }
        }
        var requested = confirmed.entrySet().stream()
                .map(e -> new EventAck(e.getKey().orderId(), e.getKey().userId(), e.getValue())).toList();
        var written = transactions.execute(status -> {
            var available = orders.lockPendingEventOwners(requested);
            var clearing = new HashMap<Owner, Integer>();
            var rows = new ArrayList<EventAck>(available.size());
            for (var order : available) {
                var owner = new Owner(order.getOrderId(), order.getUserId());
                int bits = confirmed.getOrDefault(owner, 0) & order.getEventFlags();
                if (bits == 0) {
                    continue;
                }
                if (clearing.putIfAbsent(owner, bits) != null) {
                    throw new IllegalStateException("Duplicate acknowledgment owner");
                }
                rows.add(new EventAck(owner.orderId(), owner.userId(), bits));
            }
            if (!rows.isEmpty() && orders.acknowledgeEventMasks(rows) != rows.size()) {
                throw new IllegalStateException("Incomplete order event acknowledgment");
            }
            return clearing;
        });
        if (written == null) {
            throw new IllegalStateException("Unconfirmed order event acknowledgment");
        }
        for (var group : groups) {
            for (var order : group.rows()) {
                var owner = new Owner(order.getOrderId(), order.getUserId());
                if ((written.getOrDefault(owner, 0) & group.flag()) == 0) {
                    blockedSweeps.add(group.flags());
                    break;
                }
            }
        }
        mixedRounds.increment();
        mixedGroups.add(groups.size());
        mixedRows.add(written.size());
        if (!written.isEmpty()) {
            ackBatches.increment();
            ackRows.add(written.size());
        }
    }

    private List<SeckillOrder> nextPage(int flags) {
        Cursor cursor = cursors.get(flags);
        String through = cursor == null ? null : cursor.through();
        var rows = orders.pendingEvents(flags, cursor == null ? null : cursor.after(), through, pageSize);
        if (rows.size() == pageSize) {
            String after = rows.get(rows.size() - 1).getOrderId();
            if (through == null) {
                through = orders.lastPendingOrder(flags);
            }
            if (through != null && !after.equals(through)) {
                cursors.put(flags, new Cursor(after, through));
                return rows;
            }
        }
        cursors.remove(flags);
        return rows;
    }

    private List<CompletableFuture<SeckillOrder>> dispatch(List<SeckillOrder> rows, Event event) {
        List<CompletableFuture<SeckillOrder>> sends = new ArrayList<>(rows.size());
        for (SeckillOrder row : rows) {
            if ((row.getEventFlags() & event.flag) == 0) {
                continue;
            }
            try {
                sends.add(kafka.send(topic(row, event), partitionKey(row, event), payload(row, event))
                    .orTimeout(5, TimeUnit.SECONDS).handle((result, error) -> {
                        if (error != null) {
                            log.warn("Order event {} awaiting retry for {}", event, row.getOrderId(), error);
                            return null;
                        }
                        return row;
                    }));
            } catch (RuntimeException error) {
                log.warn("Order event {} awaiting retry for {}", event, row.getOrderId(), error);
            }
        }
        return sends;
    }

    private static String partitionKey(SeckillOrder row, Event event) {
        return event == Event.PAID || row.getActivityId() == null ? row.getOrderId() : row.getActivityId().toString();
    }

    private Object payload(SeckillOrder row, Event event) {
        if (event == Event.PAID) {
            var paid = new OrderPaidMessage();
            paid.setOrderId(row.getOrderId());
            paid.setUserId(row.getUserId());
            paid.setCouponId(row.getCouponId());
            paid.setPayTime(row.getPayTime());
            return paid;
        }
        var sale = new SeckillOrderMessage();
        sale.setOrderId(row.getOrderId());
        sale.setUserId(row.getUserId());
        sale.setActivityId(row.getActivityId());
        sale.setQuantity(row.getQuantity());
        sale.setStockBucket(row.getStockBucket());
        sale.setCreateTime(row.getCreateTime());
        return sale;
    }

    private String topic(SeckillOrder row, Event event) {
        Integer bucket = row.getStockBucket();
        if (bucket == null || bucket >= 0 || bucket == SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET) {
            return event.topic;
        }
        return switch (event) {
            case CREATED -> CommonConstant.MQ_TOPIC_DURABLE_CREATED;
            case CANCELLED -> CommonConstant.MQ_TOPIC_DURABLE_CANCEL;
            case PAID -> event.topic;
        };
    }
}
