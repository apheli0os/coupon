package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurablePartitioning;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.service.KafkaDurableMetrics;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
public class KafkaDurableCancelConsumer {

    private final KafkaDurableReservationStore store;
    private final SeckillSoldOutGate soldOutGate;
    private final KafkaDurableMetrics metrics;
    private final SkuSales skus;
    private final OrderFeignClient orders;
    @Value("${mall.seckill.kafka-durable.activity-partitions:1}")
    private int activityPartitions = KafkaDurablePartitioning.DEFAULT_ACTIVITY_PARTITIONS;

    void configureActivityPartitions(int partitions) {
        KafkaDurablePartitioning.requireValidActivityPartitions(partitions, KafkaDurablePartitioning.DEFAULT_TOPIC_PARTITIONS);
        activityPartitions = partitions;
    }

    @KafkaListener(
            topics = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL,
            groupId = CommonConstant.MQ_GROUP_KAFKA_DURABLE_CANCEL,
            containerFactory = "kafkaDurableCancelListenerFactory")
    public void onCancel(SeckillOrderMessage message) {
        if (message == null || message.getActivityId() == null || message.getUserId() == null
                || message.getOrderId() == null || message.getRequestKey() == null
                || message.getAdmissionEpoch() == null || message.getAllocationSlot() == null
                || message.getAllocationVersion() == null || message.getStockBucket() == null) {
            throw new IllegalStateException("Incomplete Kafka durable cancellation");
        }
        String outcome = activityPartitions > 1
                ? store.release(
                message.getActivityId(),
                message.getStockBucket(),
                message.getUserId(),
                message.getRequestKey(),
                message.getOrderId(),
                message.getAdmissionEpoch(),
                message.getAllocationSlot(),
                message.getAllocationVersion(),
                "ORDER_CANCELLED",
                activityPartitions)
                : store.release(
                message.getActivityId(),
                message.getStockBucket(),
                message.getUserId(),
                message.getRequestKey(),
                message.getOrderId(),
                message.getAdmissionEpoch(),
                message.getAllocationSlot(),
                message.getAllocationVersion(),
                "ORDER_CANCELLED");
        if ("RETURN_TO_SKU".equals(outcome)) {
            if (skus.returnCancelledAllocation(message.getActivityId(), message.getUserId(), message.getOrderId())) {
                metrics.record("returned_after_close");
            }
        } else if ("RELEASED".equals(outcome)) {
            if (activityPartitions > 1) {
                soldOutGate.clear(message.getActivityId(),
                        KafkaDurablePartitioning.slotLane(message.getAllocationSlot(), activityPartitions));
            } else {
                soldOutGate.clear(message.getActivityId());
            }
            metrics.record("released");
        } else if (!"ALREADY_RELEASED".equals(outcome)) {
            metrics.record("release_unconfirmed");
            throw new IllegalStateException("Unconfirmed Kafka durable cancellation " + outcome);
        }
        var confirmed = orders.stockReturned(message);
        if (confirmed == null || !confirmed.isSuccess() || !Boolean.TRUE.equals(confirmed.getData())) {
            metrics.record("release_unconfirmed");
            throw new IllegalStateException("Unconfirmed order stock return");
        }
    }
}
