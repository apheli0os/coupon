package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.AdmissionMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.charset.StandardCharsets;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class AdmissionIsolationConsumerTest {
    private final AdmissionMapper mapper = mock();
    private final AdmissionIsolationConsumer consumer = new AdmissionIsolationConsumer(mapper);

    @Test
    void sharedFailureUnknownSourceAndMismatchedIdentityStayGlobal() {
        var record = record();
        consumer.isolate(record);
        record.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, CommonConstant.MQ_TOPIC_DURABLE_ORDER.getBytes(StandardCharsets.UTF_8));
        record.headers().add(OrderFailureProtocol.NAME, new byte[] {0});
        consumer.isolate(record);
        record.headers().add(OrderFailureProtocol.NAME, new byte[] {1});
        record.value().setOrderId("other");
        consumer.isolate(record);
        verifyNoInteractions(mapper);
        record.value().setOrderId("original");
        consumer.isolate(record);
        verify(mapper).isolate("original", 32L, 7L, 2, 13L);
    }

    @Test
    void ordinaryOrdersHaveTheirOwnScope() {
        var record = record();
        record.value().setActivityId(null);
        record.value().setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        record.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, CommonConstant.MQ_TOPIC_DURABLE_ORDER.getBytes(StandardCharsets.UTF_8));
        record.headers().add(OrderFailureProtocol.NAME, new byte[] {1});
        consumer.isolate(record);
        verify(mapper).isolate("original", 0L, 7L, 2, 13L);
    }

    private static ConsumerRecord<String, SeckillOrderMessage> record() {
        var message = new SeckillOrderMessage();
        message.setActivityId(32L);
        message.setUserId(7L);
        message.setOrderId("original");
        message.setDurableAdmission(true);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        return new ConsumerRecord<>(CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ, 2, 13, "original", message);
    }
}
