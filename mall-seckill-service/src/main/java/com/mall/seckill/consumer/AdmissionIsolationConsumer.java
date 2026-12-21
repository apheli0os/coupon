package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

@Component
@RequiredArgsConstructor
public class AdmissionIsolationConsumer {
    private final AdmissionMapper admissions;

    @KafkaListener(topics = CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ, groupId = "seckill-admission-isolation-v2", concurrency = "1")
    public void isolate(ConsumerRecord<String, SeckillOrderMessage> record) {
        var flag = record.headers().lastHeader(OrderFailureProtocol.NAME);
        var source = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
        var message = record.value();
        if (flag == null || !OrderFailureProtocol.isRecordFailure(flag.value()) || source == null
                || !Arrays.equals(source.value(), CommonConstant.MQ_TOPIC_DURABLE_ORDER.getBytes(StandardCharsets.UTF_8))
                || message == null || !Boolean.TRUE.equals(message.getDurableAdmission()) || message.getUserId() == null
                || record.key() == null || !record.key().equals(message.getOrderId())) {
            return;
        }
        Long activity = message.getActivityId();
        if (Integer.valueOf(SeckillOrderMessage.ORDINARY_STOCK).equals(message.getStockBucket())) {
            activity = 0L;
        } else if (!Integer.valueOf(SeckillOrderMessage.DURABLE_STOCK_BUCKET).equals(message.getStockBucket())
                || activity == null || activity <= 0) {
            return;
        }
        admissions.isolate(record.key(), activity, message.getUserId(), record.partition(), record.offset());
    }
}
