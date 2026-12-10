package com.mall.coupon.config;

import com.mall.common.constants.CommonConstant;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.ProducerListener;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
public class RefundDeadLetterPublisher implements AutoCloseable {
    private static final String DLQ_PUBLICATION = "mall.coupon.refund.dlq";
    private final ProducerFactory<byte[], byte[]> producers;
    private final KafkaTemplate<byte[], byte[]> kafka;
    private final MeterRegistry meters;

    RefundDeadLetterPublisher(ProducerFactory<byte[], byte[]> producers, MeterRegistry meters) {
        this.producers = producers;
        this.kafka = new KafkaTemplate<>(producers);
        this.kafka.setProducerListener(new ProducerListener<>() { });
        this.meters = meters;
        RefundRecordConverter.FORMAT_FAILURES.forEach(this::registerReason);
        registerReason(RefundKafkaConfig.ORDER_CONFLICT);
    }

    public void publish(ConsumerRecord<?, ?> source, String reason) {
        if (!RefundRecordConverter.FORMAT_FAILURES.contains(reason) && !RefundKafkaConfig.ORDER_CONFLICT.equals(reason)) {
            throw new IllegalArgumentException("Refund failure is not eligible for isolation");
        }
        var headers = new RecordHeaders();
        headers.add(KafkaHeaders.DLT_ORIGINAL_TOPIC, utf8(source.topic()));
        headers.add(KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP, utf8(CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED));
        headers.add(KafkaHeaders.DLT_ORIGINAL_PARTITION, ByteBuffer.allocate(Integer.BYTES).putInt(source.partition()).array());
        headers.add(KafkaHeaders.DLT_ORIGINAL_OFFSET, offsetBytes(source.offset()));
        headers.add(KafkaHeaders.DLT_ORIGINAL_TIMESTAMP, offsetBytes(source.timestamp()));
        headers.add(KafkaHeaders.DLT_EXCEPTION_MESSAGE, utf8(reason));
        var deadLetter = new ProducerRecord<>(CommonConstant.MQ_TOPIC_COUPON_ORDER_REFUNDED_DLQ, source.partition(),
                null, (byte[]) source.key(), (byte[]) source.value(), headers);
        try {
            var ack = kafka.send(deadLetter).get(11, TimeUnit.SECONDS).getRecordMetadata();
            if (!ack.hasOffset() || !deadLetter.topic().equals(ack.topic()) || source.partition() != ack.partition()) {
                throw new IllegalStateException("Refund DLQ acknowledgement coordinates differ");
            }
            meters.counter(DLQ_PUBLICATION, "result", "ack", "reason", reason).increment();
            log.warn("Refund isolated sourcePartition={} sourceOffset={} dlqPartition={} dlqOffset={} reason={}",
                    source.partition(), source.offset(), ack.partition(), ack.offset(), reason);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Refund DLQ acknowledgement interrupted");
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            meters.counter(DLQ_PUBLICATION, "result", "failed", "reason", reason).increment();
            throw new IllegalStateException("Refund DLQ acknowledgement failed: " + ex.getClass().getSimpleName());
        }
    }

    private void registerReason(String reason) {
        meters.counter(DLQ_PUBLICATION, "result", "ack", "reason", reason);
        meters.counter(DLQ_PUBLICATION, "result", "failed", "reason", reason);
    }

    private static byte[] offsetBytes(long number) {
        return ByteBuffer.allocate(Long.BYTES).putLong(number).array();
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        producers.reset();
    }
}
