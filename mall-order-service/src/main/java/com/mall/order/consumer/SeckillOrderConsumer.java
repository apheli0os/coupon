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
import java.util.function.Consumer;
import java.util.function.Function;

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
        consumeBatch(messages, orderService::createSeckillOrders, message ->
                Boolean.TRUE.equals(message.getDurableAdmission()) ? "Durable admissions require the v2 topic" : null);
    }

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_DURABLE_ORDER, groupId = CommonConstant.MQ_GROUP_DURABLE_ORDER,
            containerFactory = "seckillBatchListenerContainerFactory",
            properties = {"max.poll.records=${mall.order.kafka.max-poll-records:256}",
                    "fetch.min.bytes=${mall.order.kafka.durable-fetch-min-bytes:16384}",
                    "fetch.max.wait.ms=${mall.order.kafka.durable-fetch-max-wait-ms:20}"})
    public void onDurableMessages(List<SeckillOrderMessage> messages) {
        consumeBatch(messages, orderService::createDurableSeckillOrders, message ->
                Boolean.TRUE.equals(message.getDurableAdmission()) ? null : "Legacy messages require the legacy order topic");
    }

    private void consumeBatch(List<SeckillOrderMessage> messages, Consumer<List<SeckillOrderMessage>> handler,
            Function<SeckillOrderMessage, String> protocolRejection) {
        for (int index = 0; index < messages.size(); index++) {
            SeckillOrderMessage message = messages.get(index);
            String reason = message == null ? "Missing seckill order message" : protocolRejection.apply(message);
            if (reason != null) {
                if (index > 0) {
                    createOrders(messages.subList(0, index), handler);
                }
                throw new BatchListenerFailedException(reason, index);
            }
        }
        createOrders(messages, handler);
    }

    private void createOrders(List<SeckillOrderMessage> messages, Consumer<List<SeckillOrderMessage>> handler) {
        try {
            handler.accept(messages);
        } catch (SeckillOrderBatchFailure failure) {
            throw new BatchListenerFailedException(failure.getMessage(), failure.getCause(), failure.index());
        }
        log.debug("Processed seckill order batch count={}", messages.size());
    }
}
