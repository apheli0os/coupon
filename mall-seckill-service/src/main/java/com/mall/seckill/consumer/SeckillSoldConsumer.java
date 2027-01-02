package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SoldContribution;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.OrderCreationSignals;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillSoldConsumer {

    private static final int DEFAULT_BATCH_FETCH_MIN_BYTES = 8192;
    private static final int MAX_BATCH_FETCH_WAIT_MS = 500;

    private final SeckillActivityMapper activities;
    private final AdmissionMapper admissions;
    private final AdmissionInventory inventory;
    private final TransactionOperations transactions;
    private OrderCreationSignals signals;
    private volatile boolean fastInsert;
    private volatile int fetchWaitMs;
    private volatile int fetchMinBytes;
    private Counter fastBatches;
    private Counter fastRows;
    private Counter rereads;
    private Counter entryBatches;
    private Counter entryMessages;

    @Autowired(required = false)
    void configureSales(@Value("${mall.seckill.sales.fast-insert:false}") boolean enabled, MeterRegistry registry) {
        fastInsert = enabled;
        if (registry == null) {
            return;
        }
        fastBatches = registry.counter("mall.seckill.sales.fast.batches");
        fastRows = registry.counter("mall.seckill.sales.fast.rows");
        rereads = registry.counter("mall.seckill.sales.fast.rereads");
        entryBatches = registry.counter("mall.seckill.sales.entry.batches");
        entryMessages = registry.counter("mall.seckill.sales.entry.messages");
        registry.gauge("mall.seckill.sales.fast.enabled", this, consumer -> consumer.fastInsert ? 1 : 0);
    }

    @Autowired(required = false)
    void configureSalesFetch(
            @Value("${mall.seckill.sales.fetch-wait-ms:0}") int waitMs,
            @Value("${mall.seckill.sales.fetch-min-bytes:0}") int minBytes,
            ObjectProvider<MeterRegistry> registries) {
        if (waitMs < 0 || waitMs > MAX_BATCH_FETCH_WAIT_MS) {
            throw new IllegalArgumentException("Sales fetch wait must be 0..500 ms");
        }
        if (minBytes < 0) {
            throw new IllegalArgumentException("Sales fetch min bytes must be non-negative");
        }
        fetchWaitMs = waitMs;
        fetchMinBytes = minBytes;
        MeterRegistry registry = registries == null ? null : registries.getIfAvailable();
        if (registry != null) {
            registry.gauge("mall.seckill.sales.fetch_wait_ms", this, consumer -> consumer.fetchWaitMs);
        }
    }

    public String[] salesFetchProperties() {
        int waitMs = fetchWaitMs;
        int minBytes = fetchMinBytes;
        if (waitMs <= 0 && minBytes <= 0) {
            return new String[0];
        }
        var options = new ArrayList<String>(2);
        if (waitMs > 0) {
            options.add("fetch.max.wait.ms=" + waitMs);
            options.add("fetch.min.bytes=" + (minBytes > 0 ? minBytes : DEFAULT_BATCH_FETCH_MIN_BYTES));
        } else {
            options.add("fetch.min.bytes=" + minBytes);
        }
        return options.toArray(String[]::new);
    }

    @Autowired(required = false)
    void attachSignals(OrderCreationSignals signals) {
        this.signals = signals;
    }

    private record ActivityBatch(Map<String, Integer> updates, Set<String> durableOrders, Map<String, AdmissionOwner> releases) {
        ActivityBatch() {
            this(new LinkedHashMap<>(), new LinkedHashSet<>(), new TreeMap<>());
        }
    }

    @KafkaListener(topics = "#{@purchaseGroups.creationTopics()}",
            groupId = "#{@purchaseGroups.sales()}",
            concurrency = "${mall.seckill.sales.concurrency:${spring.kafka.listener.concurrency:4}}",
            containerFactory = "soldBatchListenerFactory",
            properties = "#{__listener.salesFetchProperties()}")
    public void onSoldBatch(List<SeckillOrderMessage> messages) {
        int validMessages = apply(messages, false);
        recordEntry(validMessages);
        if (signals != null) {
            try {
                signals.afterCreation(messages);
            } catch (RuntimeException failure) {
                log.warn("Order creation notification failed after sales were committed", failure);
            }
        }
    }

    private void recordEntry(int validMessages) {
        if (validMessages <= 0 || entryBatches == null || entryMessages == null) {
            return;
        }
        try {
            entryBatches.increment();
            entryMessages.increment(validMessages);
        } catch (RuntimeException ignored) {
            log.debug("Sales entry metric recording skipped", ignored);
        }
    }

    @KafkaListener(topics = {CommonConstant.MQ_TOPIC_SECKILL_CANCEL, CommonConstant.MQ_TOPIC_DURABLE_CANCEL},
            groupId = "seckill-cancel-counter-group",
            concurrency = "${mall.seckill.kafka.cancel-concurrency:${spring.kafka.listener.concurrency:4}}",
            containerFactory = "soldBatchListenerFactory")
    public void onCancelBatch(List<SeckillOrderMessage> messages) {
        apply(messages, true);
    }

    private int apply(List<SeckillOrderMessage> messages, boolean cancelled) {
        if (messages == null) {
            return 0;
        }
        int validMessages = 0;
        Map<Long, ActivityBatch> groups = new TreeMap<>();
        for (SeckillOrderMessage message : messages) {
            if (message != null && scope(message) != null && message.getOrderId() != null) {
                validMessages++;
                int quantity = message.getQuantity() == null ? 1 : message.getQuantity();
                var batch = groups.computeIfAbsent(scope(message), key -> new ActivityBatch());
                batch.updates().putIfAbsent(message.getOrderId(), cancelled ? 0 : quantity);
                if (cancelled && message.getUserId() != null
                        && !Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(message.getStockBucket())) {
                    var owner = new AdmissionOwner(message.getOrderId(), message.getUserId(), scope(message));
                    batch.releases().putIfAbsent(owner.orderId(), owner);
                }
                if (durableAdmission(message)) {
                    batch.durableOrders().add(message.getOrderId());
                }
            }
        }
        boolean tryFresh = fastInsert && !cancelled && messages.stream().allMatch(message -> message != null
                && Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(message.getStockBucket()));
        RuntimeException firstFailure = null;
        for (var entry : groups.entrySet()) {
            try {
                applyGroup(entry.getKey(), entry.getValue(), cancelled, tryFresh);
            } catch (MissingActivityException | DataIntegrityViolationException failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
        return validMessages;
    }

    private void applyGroup(long id, ActivityBatch batch, boolean cancelled, boolean tryFresh) {
        if (id == 0) {
            batch.releases().values().forEach(owner -> transactions.executeWithoutResult(tx ->
                    inventory.release(0, owner.userId(), owner.orderId())));
            acknowledge(id, batch);
            return;
        }
        if (tryFresh && tryInsertSales(id, batch.updates())) {
            return;
        }
        transactions.executeWithoutResult(tx -> {
            persist(id, batch.updates(), cancelled);
            if (!batch.releases().isEmpty()) {
                release(id, List.copyOf(batch.releases().values()));
            }
            acknowledge(id, batch);
        });
    }

    private void acknowledge(long activityId, ActivityBatch batch) {
        if (!batch.durableOrders().isEmpty()) {
            admissions.delivered(activityId, List.copyOf(batch.durableOrders()));
        }
    }

    private void release(long activityId, List<AdmissionOwner> owners) {
        if (owners.size() == 1) {
            owners.forEach(owner -> inventory.release(activityId, owner.userId(), owner.orderId()));
            return;
        }
        for (int start = 0; start < owners.size(); start += 500) {
            inventory.releaseBatch(activityId, owners.subList(start, Math.min(start + 500, owners.size())));
        }
    }

    private boolean tryInsertSales(long activityId, Map<String, Integer> updates) {
        if (TransactionSynchronizationManager.isActualTransactionActive()
                || TransactionSynchronizationManager.isSynchronizationActive()) {
            return false;
        }
        var rows = new ArrayList<SoldContribution>(updates.size());
        long quantity = 0;
        for (var entry : updates.entrySet()) {
            if (entry.getValue() <= 0) {
                return false;
            }
            quantity += entry.getValue();
            rows.add(new SoldContribution(entry.getKey(), entry.getValue()));
        }
        if (quantity > Integer.MAX_VALUE) {
            return false;
        }
        int delta = (int) quantity;
        boolean applied = Boolean.TRUE.equals(transactions.execute(tx -> {
            if (!tx.isNewTransaction()) {
                return false;
            }
            int affected = activities.tryAddSales(activityId, delta);
            if (affected == 0) {
                return false;
            }
            if (affected != 1) {
                throw new DataIntegrityViolationException("Ambiguous activity during sales update");
            }
            try {
                insertAll(activityId, rows);
            } catch (DuplicateKeyException replay) {
                tx.setRollbackOnly();
                return false;
            }
            return true;
        }));
        try {
            if (applied) {
                fastBatches.increment();
                fastRows.increment(rows.size());
            } else {
                rereads.increment();
            }
        } catch (RuntimeException ignored) {
            return applied;
        }
        return applied;
    }

    private void insertAll(long activityId, List<SoldContribution> rows) {
        if (activities.insertContributions(activityId, rows) != rows.size()) {
            throw new DataIntegrityViolationException("Incomplete sales contribution insert");
        }
    }

    private void persist(long activityId, Map<String, Integer> updates, boolean cancelled) {
        if (activities.lockActivity(activityId) == null) {
            throw new MissingActivityException(activityId);
        }
        Map<String, Integer> previous = new HashMap<>();
        for (var row : activities.contributions(activityId, List.copyOf(updates.keySet()))) {
            if (!updates.containsKey(row.orderId()) || previous.putIfAbsent(row.orderId(), row.quantity()) != null) {
                throw new DataIntegrityViolationException("Ambiguous order identity in sales contributions");
            }
        }
        var inserts = new ArrayList<SoldContribution>();
        var removals = new ArrayList<String>();
        long delta = 0;
        for (var update : updates.entrySet()) {
            Integer old = previous.get(update.getKey());
            if (old == null) {
                if (!cancelled && update.getValue() <= 0) {
                    throw new DataIntegrityViolationException("Invalid sales quantity");
                }
                inserts.add(new SoldContribution(update.getKey(), update.getValue()));
                delta += update.getValue();
            } else if (cancelled && old != 0) {
                removals.add(update.getKey());
                delta -= old;
            }
        }
        if (delta > Integer.MAX_VALUE || delta < Integer.MIN_VALUE) {
            throw new DataIntegrityViolationException("Sales change exceeds counter range");
        }
        if (!inserts.isEmpty()) {
            insertAll(activityId, inserts);
        }
        if (!removals.isEmpty() && activities.cancelContributions(activityId, removals) != removals.size()) {
            throw new DataIntegrityViolationException("Incomplete sales cancellation");
        }
        if (delta != 0 && activities.addContributions(activityId, (int) delta) != 1) {
            throw new DataIntegrityViolationException("Missing activity during sales update");
        }
    }

    private static boolean durableAdmission(SeckillOrderMessage message) {
        Integer bucket = message.getStockBucket();
        if (Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(bucket)) {
            return false;
        }
        return bucket == null || bucket < 0 || Boolean.TRUE.equals(message.getDurableAdmission());
    }

    private Long scope(SeckillOrderMessage message) {
        return Integer.valueOf(SeckillOrderMessage.ORDINARY_STOCK).equals(message.getStockBucket())
                ? Long.valueOf(0) : message.getActivityId();
    }

    private static final class MissingActivityException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        MissingActivityException(long id) {
            super("Missing activity " + id);
        }
    }
}
