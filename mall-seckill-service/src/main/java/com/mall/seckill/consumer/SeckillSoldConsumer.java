package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SoldContribution;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.OrderCreationSignals;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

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

    private final SeckillActivityMapper activities;
    private final AdmissionMapper admissions;
    private final AdmissionInventory inventory;
    private final TransactionOperations transactions;
    private OrderCreationSignals signals;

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
            groupId = "#{@purchaseGroups.sales()}", containerFactory = "soldBatchListenerFactory")
    public void onSoldBatch(List<SeckillOrderMessage> messages) {
        apply(messages, false);
        if (signals != null) {
            try {
                signals.afterCreation(messages);
            } catch (RuntimeException failure) {
                log.warn("Order creation notification failed after sales were committed", failure);
            }
        }
    }

    @KafkaListener(topics = {CommonConstant.MQ_TOPIC_SECKILL_CANCEL, CommonConstant.MQ_TOPIC_DURABLE_CANCEL},
            groupId = "seckill-cancel-counter-group", containerFactory = "soldBatchListenerFactory")
    public void onCancelBatch(List<SeckillOrderMessage> messages) {
        apply(messages, true);
    }

    private void apply(List<SeckillOrderMessage> messages, boolean cancelled) {
        if (messages == null) {
            return;
        }
        Map<Long, ActivityBatch> groups = new TreeMap<>();
        for (SeckillOrderMessage message : messages) {
            if (message != null && scope(message) != null && message.getOrderId() != null) {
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
        RuntimeException firstFailure = null;
        for (var entry : groups.entrySet()) {
            try {
                applyGroup(entry.getKey(), entry.getValue(), cancelled);
            } catch (MissingActivityException | DataIntegrityViolationException failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private void applyGroup(long id, ActivityBatch batch, boolean cancelled) {
        if (id == 0) {
            batch.releases().values().forEach(owner -> transactions.executeWithoutResult(tx ->
                    inventory.release(0, owner.userId(), owner.orderId())));
            acknowledge(id, batch);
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

    private void persist(long activityId, Map<String, Integer> updates, boolean cancelled) {
        if (activities.lockActivity(activityId) == null) {
            throw new MissingActivityException(activityId);
        }
        Map<String, Integer> previous = new HashMap<>();
        activities.contributions(activityId, List.copyOf(updates.keySet()))
                .forEach(row -> previous.put(row.orderId(), row.quantity()));
        List<SoldContribution> changes = new ArrayList<>();
        int delta = 0;
        for (var update : updates.entrySet()) {
            Integer old = previous.get(update.getKey());
            if (old == null || cancelled && old != 0) {
                changes.add(new SoldContribution(update.getKey(), update.getValue()));
                delta += update.getValue() - (old == null ? 0 : old);
            }
        }
        if (!changes.isEmpty()) {
            activities.saveContributions(activityId, changes);
            if (delta != 0) {
                activities.addContributions(activityId, delta);
            }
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
