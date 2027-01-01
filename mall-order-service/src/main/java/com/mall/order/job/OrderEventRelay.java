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

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

@Slf4j
@Component
public final class OrderEventRelay implements DisposableBean {

    static final long CREATED_ACK_REUSE_TTL_NANOS = TimeUnit.SECONDS.toNanos(5);
    static final int MAX_REUSABLE_CREATED_ACKS = 1024;

    private final SeckillOrderMapper orders;
    private final KafkaTemplate<String, Object> kafka;
    private final TransactionOperations transactions;
    private final int pageSize;
    private final int maxRounds;
    private final boolean skipLocked;
    private final long wakeDelayMs;
    private volatile boolean combinedAck;
    private volatile boolean reuseCreatedAck;
    private final LongAdder mixedRounds = new LongAdder();
    private final LongAdder mixedGroups = new LongAdder();
    private final LongAdder mixedRows = new LongAdder();
    private final LongAdder ackBatches = new LongAdder();
    private final LongAdder ackRows = new LongAdder();
    private final LongAdder createdSent = new LongAdder();
    private final LongAdder createdSkipped = new LongAdder();
    private final LongAdder createdReused = new LongAdder();
    private final LongAdder createdAcked = new LongAdder();
    private final Map<Integer, Cursor> cursors = new HashMap<>();
    private final Set<Integer> blockedSweeps = new HashSet<>();
    private final LinkedHashMap<Owner, ReusableCreatedAck> reusableCreatedAcks = new LinkedHashMap<>();
    private final AtomicBoolean wakeScheduled = new AtomicBoolean();
    private volatile OrderDbContext dbContext;
    private final ScheduledExecutorService wakeExecutor;
    private final LongSupplier clock;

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
        this(orders, kafka, transactions, pageSize, maxRounds, skipLocked, wakeDelayMs, wakeExecutor, System::nanoTime);
    }

    OrderEventRelay(SeckillOrderMapper orders, KafkaTemplate<String, Object> kafka,
                    TransactionOperations transactions, int pageSize, int maxRounds,
                    boolean skipLocked, long wakeDelayMs, ScheduledExecutorService wakeExecutor,
                    LongSupplier clock) {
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
        this.clock = clock == null ? System::nanoTime : clock;
    }

    private record Cursor(String after, String through) { }

    private record PendingDispatch(int flags, Event event, int expected,
                                   List<CompletableFuture<SeckillOrder>> sends,
                                   List<SeckillOrder> reused) { }

    private record PendingAck(int flags, int flag, List<SeckillOrder> rows, Set<Owner> reusedOwners) { }

    private record RowKey(String orderId, Long userId) { }

    private record AckResult(int updatedRows, int createdAcked, int createdSkipped,
                             List<SeckillOrder> cacheableCreated) { }

    private record ReusableCreatedAck(Long activityId, Integer quantity, Integer stockBucket,
                                      LocalDateTime createTime, long expiresAtNanos) {
        boolean matches(SeckillOrder row) {
            return Objects.equals(activityId, row.getActivityId())
                    && Objects.equals(quantity, row.getQuantity())
                    && Objects.equals(stockBucket, row.getStockBucket())
                    && Objects.equals(createTime, row.getCreateTime());
        }
    }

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
        reuseCreatedAck = skipLocked
                && environment.getProperty("mall.order.outbox-reuse-created-ack", Boolean.class, false);
    }

    @Autowired(required = false)
    void bindMeters(MeterRegistry registry) {
        if (registry != null) {
            registry.gauge("mall.order.outbox.wake_delay_ms", this, relay -> relay.wakeDelayMs);
            registry.gauge("mall.order.outbox.combined.enabled", this, relay -> relay.combinedAck ? 1 : 0);
            registry.gauge("mall.order.outbox.created.reuse.enabled", this, relay -> relay.reuseCreatedAck ? 1 : 0);
            FunctionCounter.builder("mall.order.outbox.combined.rounds", mixedRounds, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.combined.groups", mixedGroups, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.combined.rows", mixedRows, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.ack.batches", ackBatches, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.ack.rows", ackRows, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.created.sent", createdSent, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.created.skipped", createdSkipped, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.created.reused", createdReused, LongAdder::sum).register(registry);
            FunctionCounter.builder("mall.order.outbox.created.acked", createdAcked, LongAdder::sum).register(registry);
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
        long now = clock.getAsLong();
        if (reuseCreatedAck) {
            evictExpiredCreatedAcks(now);
        }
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
                    dispatches.add(dispatch(flags, rows, event, now));
                }
            }
        }
        var acknowledgments = new ArrayList<PendingAck>(dispatches.size());
        for (var item : dispatches) {
            var sent = item.sends().stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
            if (item.event() == Event.CREATED && !sent.isEmpty()) {
                createdSent.add(sent.size());
            }
            List<SeckillOrder> acknowledged;
            Set<Owner> reusedOwners = Set.of();
            if (item.reused().isEmpty()) {
                acknowledged = sent;
            } else {
                acknowledged = new ArrayList<>(item.reused().size() + sent.size());
                acknowledged.addAll(item.reused());
                acknowledged.addAll(sent);
                var owners = new HashSet<Owner>(item.reused().size());
                for (var row : item.reused()) {
                    Owner owner = ownerOf(row);
                    if (owner != null) {
                        owners.add(owner);
                    }
                }
                reusedOwners = owners;
            }
            if (!acknowledged.isEmpty()) {
                acknowledgments.add(new PendingAck(item.flags(), item.event().flag, acknowledged, reusedOwners));
            }
            if (acknowledged.size() != item.expected()) {
                blockedSweeps.add(item.flags());
            }
        }
        if (combinedAck && canCombine(acknowledgments)) {
            acknowledgeTogether(acknowledgments);
        } else if (!acknowledgments.isEmpty()) {
            AckResult result = transactions.execute(status -> {
                int updated = 0;
                int ackedCreated = 0;
                int skippedCreated = 0;
                List<SeckillOrder> cacheable = List.of();
                for (var ack : acknowledgments) {
                    List<SeckillOrder> target = skipLocked
                            ? orders.lockAcknowledgeableEvents(ack.flag(), ack.rows())
                            : ack.rows();
                    if (target != null && !target.isEmpty()) {
                        int rows = orders.acknowledgeEvents(ack.flag(), target);
                        if (rows > 0) {
                            updated += rows;
                            if (ack.flag() == Event.CREATED.flag) {
                                ackedCreated += rows;
                            }
                        }
                    }
                    if (target == null || target.size() < ack.rows().size()) {
                        blockedSweeps.add(ack.flags());
                        if (skipLocked && ack.flag() == Event.CREATED.flag) {
                            var locked = lockedKeys(target);
                            for (var row : ack.rows()) {
                                if (!locked.contains(rowKey(row))) {
                                    skippedCreated++;
                                    Owner owner = ownerOf(row);
                                    if (reuseCreatedAck && owner != null && !ack.reusedOwners().contains(owner)) {
                                        if (cacheable.isEmpty()) {
                                            cacheable = new ArrayList<>();
                                        }
                                        cacheable.add(row);
                                    }
                                }
                            }
                        }
                    }
                }
                return new AckResult(updated, ackedCreated, skippedCreated, cacheable);
            });
            if (result != null) {
                if (result.updatedRows() > 0) {
                    ackBatches.increment();
                    ackRows.add(result.updatedRows());
                }
                if (result.createdAcked() > 0) {
                    createdAcked.add(result.createdAcked());
                }
                if (result.createdSkipped() > 0) {
                    createdSkipped.add(result.createdSkipped());
                }
                if (reuseCreatedAck && !result.cacheableCreated().isEmpty()) {
                    rememberSkippedCreatedAcks(result.cacheableCreated(), clock.getAsLong());
                }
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
        int ackedCreated = 0;
        int skippedCreated = 0;
        List<SeckillOrder> cacheableCreated = List.of();
        for (var group : groups) {
            boolean groupBlocked = false;
            boolean createdGroup = group.flag() == Event.CREATED.flag;
            for (var order : group.rows()) {
                var owner = new Owner(order.getOrderId(), order.getUserId());
                if ((written.getOrDefault(owner, 0) & group.flag()) == 0) {
                    if (!groupBlocked) {
                        blockedSweeps.add(group.flags());
                        groupBlocked = true;
                    }
                    if (createdGroup) {
                        skippedCreated++;
                        if (reuseCreatedAck && !group.reusedOwners().contains(owner)) {
                            if (cacheableCreated.isEmpty()) {
                                cacheableCreated = new ArrayList<>();
                            }
                            cacheableCreated.add(order);
                        }
                    }
                } else if (createdGroup) {
                    ackedCreated++;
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
        if (ackedCreated > 0) {
            createdAcked.add(ackedCreated);
        }
        if (skippedCreated > 0) {
            createdSkipped.add(skippedCreated);
        }
        if (reuseCreatedAck && !cacheableCreated.isEmpty()) {
            rememberSkippedCreatedAcks(cacheableCreated, clock.getAsLong());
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

    private PendingDispatch dispatch(int flags, List<SeckillOrder> rows, Event event, long now) {
        List<CompletableFuture<SeckillOrder>> sends = new ArrayList<>(rows.size());
        List<SeckillOrder> reused = List.of();
        for (SeckillOrder row : rows) {
            if ((row.getEventFlags() & event.flag) == 0) {
                continue;
            }
            if (event == Event.CREATED && consumeReusableCreatedAck(row, now)) {
                if (reused.isEmpty()) {
                    reused = new ArrayList<>();
                }
                reused.add(row);
                createdReused.increment();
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
        return new PendingDispatch(flags, event, rows.size(), sends, reused);
    }

    private static Owner ownerOf(SeckillOrder row) {
        if (row == null || row.getOrderId() == null || row.getOrderId().isBlank()
                || row.getUserId() == null || row.getUserId() <= 0) {
            return null;
        }
        return new Owner(row.getOrderId(), row.getUserId());
    }

    private static RowKey rowKey(SeckillOrder row) {
        return new RowKey(row.getOrderId(), row.getUserId());
    }

    private static Set<RowKey> lockedKeys(List<SeckillOrder> target) {
        if (target == null || target.isEmpty()) {
            return Set.of();
        }
        var keys = new HashSet<RowKey>(target.size());
        for (var row : target) {
            if (row != null) {
                keys.add(rowKey(row));
            }
        }
        return keys;
    }

    private void evictExpiredCreatedAcks(long now) {
        var iterator = reusableCreatedAcks.entrySet().iterator();
        while (iterator.hasNext()) {
            if (iterator.next().getValue().expiresAtNanos() - now <= 0) {
                iterator.remove();
            } else {
                break;
            }
        }
    }

    private boolean consumeReusableCreatedAck(SeckillOrder row, long now) {
        if (!reuseCreatedAck || reusableCreatedAcks.isEmpty()) {
            return false;
        }
        Owner owner = ownerOf(row);
        if (owner == null) {
            return false;
        }
        ReusableCreatedAck cached = reusableCreatedAcks.remove(owner);
        if (cached == null || cached.expiresAtNanos() - now <= 0) {
            return false;
        }
        return cached.matches(row);
    }

    private void rememberSkippedCreatedAcks(List<SeckillOrder> rows, long now) {
        evictExpiredCreatedAcks(now);
        long expiresAt = now + CREATED_ACK_REUSE_TTL_NANOS;
        for (var row : rows) {
            Owner owner = ownerOf(row);
            if (owner == null) {
                continue;
            }
            reusableCreatedAcks.remove(owner);
            while (reusableCreatedAcks.size() >= MAX_REUSABLE_CREATED_ACKS) {
                var oldest = reusableCreatedAcks.keySet().iterator();
                if (oldest.hasNext()) {
                    oldest.next();
                    oldest.remove();
                }
            }
            reusableCreatedAcks.put(owner, new ReusableCreatedAck(
                    row.getActivityId(), row.getQuantity(), row.getStockBucket(), row.getCreateTime(), expiresAt));
        }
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
