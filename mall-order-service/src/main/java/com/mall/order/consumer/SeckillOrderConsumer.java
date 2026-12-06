package com.mall.order.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 秒杀订单消费者（Kafka）。
 *
 * <p>集群消费 + at-least-once；异常抛出后由 Kafka 重投，配合
 * Redis Token 原子 CAS 与 DB 活跃唯一索引 (activity_id, user_id, active_flag) 实现幂等。
 * 15 分钟关单改由 {@link OrderTimeoutConsumer} 定时扫描，不再依赖 MQ 延迟消息。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillOrderConsumer {

    private final OrderService orderService;

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_SECKILL,
            groupId = CommonConstant.MQ_GROUP_SECKILL_ORDER,
            containerFactory = "seckillBatchListenerContainerFactory",
            properties = {"max.poll.records=${mall.order.kafka.max-poll-records:256}",
                    "fetch.min.bytes=${mall.order.kafka.fetch-min-bytes:32768}",
                    "fetch.max.wait.ms=${mall.order.kafka.fetch-max-wait-ms:20}"})
    public void onMessages(List<SeckillOrderMessage> messages) {
        for (int index = 0; index < messages.size(); index++) {
            SeckillOrderMessage message = messages.get(index);
            if (message == null || Boolean.TRUE.equals(message.getDurableAdmission())) {
                if (index > 0) {
                    consumeBatch(messages.subList(0, index));
                }
                String reason = message == null ? "Missing seckill order message" : "Durable admissions require the v2 topic";
                throw new BatchListenerFailedException(reason, index);
            }
        }
        consumeBatch(messages);
    }

    private void consumeBatch(List<SeckillOrderMessage> messages) {
        try {
            orderService.createSeckillOrders(messages);
        } catch (SeckillOrderBatchFailure e) {
            throw new BatchListenerFailedException(e.getMessage(), e.getCause(), e.index());
        }
        log.debug("秒杀订单批量消费完成 count={}", messages.size());
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_DURABLE_ORDER, groupId = CommonConstant.MQ_GROUP_DURABLE_ORDER,
            properties = {"fetch.min.bytes=${mall.order.kafka.fetch-min-bytes:8192}",
                    "fetch.max.wait.ms=${mall.order.kafka.fetch-max-wait-ms:60}"})
    public void onDurableMessage(SeckillOrderMessage message) {
        if (!Boolean.TRUE.equals(message.getDurableAdmission())) {
            throw new IllegalArgumentException("Legacy messages require the legacy order topic");
        }
        consume(message);
    }

    private void consume(SeckillOrderMessage message) {
        try {
            orderService.createSeckillOrder(message);
            log.debug("秒杀订单消费完成 orderId={} userId={}", message.getOrderId(), message.getUserId());
        } catch (Exception e) {
            log.error("秒杀订单消费失败，由 Kafka 重投 orderId={}", message.getOrderId(), e);
            throw e;
        }
    }
}
