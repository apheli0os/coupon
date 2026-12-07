package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SoldContribution;
import com.mall.seckill.service.AdmissionInventory;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

@Component
@RequiredArgsConstructor
public class SeckillSoldConsumer {

    private final SeckillActivityMapper activities;
    private final AdmissionMapper admissions;
    private final AdmissionInventory inventory;

    private record ActivityBatch(Map<String, Integer> updates, Set<String> durableOrders) {
        ActivityBatch() {
            this(new LinkedHashMap<>(), new LinkedHashSet<>());
        }
    }

    @Transactional
    @KafkaListener(topics = {CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED, CommonConstant.MQ_TOPIC_DURABLE_CREATED},
            groupId = CommonConstant.MQ_GROUP_SECKILL_SOLD, containerFactory = "soldBatchListenerFactory")
    public void onSoldBatch(List<SeckillOrderMessage> messages) {
        apply(messages, false);
    }

    @Transactional
    @KafkaListener(topics = {CommonConstant.MQ_TOPIC_SECKILL_CANCEL, CommonConstant.MQ_TOPIC_DURABLE_CANCEL},
            groupId = "seckill-cancel-counter-group", containerFactory = "soldBatchListenerFactory")
    public void onCancelBatch(List<SeckillOrderMessage> messages) {
        apply(messages, true);
        if (messages != null) {
            messages.stream().filter(m -> m != null && scope(m) != null && m.getUserId() != null && m.getOrderId() != null)
                    .forEach(m -> inventory.release(scope(m), m.getUserId(), m.getOrderId()));
        }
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
                if (durableAdmission(message)) {
                    batch.durableOrders().add(message.getOrderId());
                }
            }
        }
        groups.forEach((id, batch) -> {
            if (id != 0) {
                persist(id, batch.updates(), cancelled);
            }
            if (!batch.durableOrders().isEmpty()) {
                admissions.delivered(id, List.copyOf(batch.durableOrders()));
            }
        });
    }

    private void persist(long activityId, Map<String, Integer> updates, boolean cancelled) {
        if (activities.lockActivity(activityId) == null) {
            throw new IllegalStateException("Missing activity " + activityId);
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
        return bucket == null || bucket < 0 || Boolean.TRUE.equals(message.getDurableAdmission());
    }

    private Long scope(SeckillOrderMessage message) {
        return Integer.valueOf(SeckillOrderMessage.ORDINARY_STOCK).equals(message.getStockBucket())
                ? Long.valueOf(0) : message.getActivityId();
    }
}
