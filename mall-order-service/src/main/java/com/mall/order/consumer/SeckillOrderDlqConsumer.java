package com.mall.order.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * 死信队列兜底：Kafka 重试耗尽的秒杀订单消息进入 *.DLQ topic。
 * 只记录详细上下文并告警，由运维/定时任务人工补偿，避免消息静默丢失。
 */
@Slf4j
@Component
public class SeckillOrderDlqConsumer {

    @KafkaListener(topics = {CommonConstant.MQ_TOPIC_SECKILL_DLQ, CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ, OrderFailureProtocol.RETRY_DLQ},
            groupId = "seckill-order-dlq-monitor-group",
            containerFactory = "dlqKafkaListenerContainerFactory")
    public void onMessage(SeckillOrderMessage message, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("[DLQ-ALERT] topic={} partition={} offset={} orderId={} userId={} activityId={} bucket={}",
                topic, partition, offset, message.getOrderId(),
                message.getUserId(), message.getActivityId(), message.getStockBucket());
    }
}
