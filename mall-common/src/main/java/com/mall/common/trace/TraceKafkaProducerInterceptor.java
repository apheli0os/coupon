package com.mall.common.trace;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.message.SeckillOrderMessage;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.nio.charset.StandardCharsets;
import java.util.Map;

public class TraceKafkaProducerInterceptor implements ProducerInterceptor<Object, Object> {

    @Override
    public ProducerRecord<Object, Object> onSend(ProducerRecord<Object, Object> record) {
        if (record != null && record.headers().lastHeader(CommonConstant.TRACE_ID_HEADER) == null) {
            String original = source(record.value());
            String resolved = TraceIdSupport.isValid(original) ? original.trim() : TraceIdSupport.currentOrNew();
            record.headers().add(CommonConstant.TRACE_ID_HEADER, resolved.getBytes(StandardCharsets.UTF_8));
        }
        if (record != null && CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER.equals(record.topic())) {
            try {
                var parent = TraceOperation.currentSendHeader();
                if (parent != null && record.headers().lastHeader(TraceParent.HEADER) == null) {
                    record.headers().add(TraceParent.HEADER, parent.getBytes(StandardCharsets.US_ASCII));
                }
            } catch (RuntimeException ignored) {
            }
        }
        return record;
    }

    private static String source(Object message) {
        if (message instanceof SeckillOrderMessage order) {
            return order.getOriginTraceId();
        }
        if (message instanceof CouponClaimMessage claim) {
            return claim.getOriginTraceId();
        }
        return null;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }
}
