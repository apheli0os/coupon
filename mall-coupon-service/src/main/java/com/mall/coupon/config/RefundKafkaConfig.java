package com.mall.coupon.config;

import com.mall.coupon.config.RefundRecordConverter.InvalidRefundRecord;
import com.mall.coupon.domain.exception.RefundOrderConflict;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class RefundKafkaConfig {
    public static final String LISTENER_ID = "coupon-order-refunded";
    static final String INFRASTRUCTURE = "infrastructure";
    static final String ORDER_CONFLICT = "order_conflict";
    private static final String DELIVERY_FAILURE = "mall.coupon.refund.delivery.failure";
    private static final long RETRY_DELAY_MS = 1000L;

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> refundKafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> defaultConsumers,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            RefundDeadLetterPublisher publisher,
            MeterRegistry meters) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        var props = new HashMap<>(defaultConsumers.getConfigurationProperties());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        configurer.configure(factory, new DefaultKafkaConsumerFactory<>(props));
        factory.setBatchListener(false);
        factory.setRecordMessageConverter(new RefundRecordConverter());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.getContainerProperties().setSyncCommits(true);
        factory.getContainerProperties().setTransactionManager(null);
        factory.setCommonErrorHandler(refundErrorHandler(publisher, meters));
        return factory;
    }

    @Bean
    public RefundDeadLetterPublisher refundDeadLetterPublisher(
            @Qualifier("kafkaTemplate") KafkaTemplate<?, ?> normalKafka,
            @Value("${mall.kafka.refund.dlq.max-message-bytes:2097152}") int maxMessageBytes,
            MeterRegistry meters) {
        var props = new HashMap<>(normalKafka.getProducerFactory().getConfigurationProperties());
        props.remove(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        props.remove(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000);
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, maxMessageBytes);
        return new RefundDeadLetterPublisher(new DefaultKafkaProducerFactory<>(props), meters);
    }

    DefaultErrorHandler refundErrorHandler(RefundDeadLetterPublisher publisher, MeterRegistry meters) {
        RefundRecordConverter.FORMAT_FAILURES.forEach(reason -> meters.counter(DELIVERY_FAILURE, "reason", reason));
        meters.counter(DELIVERY_FAILURE, "reason", ORDER_CONFLICT);
        meters.counter(DELIVERY_FAILURE, "reason", INFRASTRUCTURE);
        var handler = new DefaultErrorHandler(
                (record, error) -> publisher.publish(record, isolationReason(error)),
                new FixedBackOff(RETRY_DELAY_MS, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(), true);
        handler.setBackOffFunction((record, error) -> {
            if (findCause(error, InvalidRefundRecord.class) != null) {
                return new FixedBackOff(RETRY_DELAY_MS, 1);
            }
            if (findCause(error, RefundOrderConflict.class) != null) {
                return new FixedBackOff(RETRY_DELAY_MS, 2);
            }
            return null;
        });
        handler.setAckAfterHandle(true);
        handler.setLogLevel(KafkaException.Level.DEBUG);
        handler.setResetStateOnExceptionChange(true);
        handler.setResetStateOnRecoveryFailure(true);
        handler.setRetryListeners((record, error, attempt) ->
                meters.counter(DELIVERY_FAILURE, "reason", isolationReason(error)).increment());
        return handler;
    }

    private static String isolationReason(Throwable error) {
        var format = findCause(error, InvalidRefundRecord.class);
        if (format != null) {
            return format.getMessage();
        }
        return findCause(error, RefundOrderConflict.class) != null ? ORDER_CONFLICT : INFRASTRUCTURE;
    }

    private static <T extends Throwable> T findCause(Throwable error, Class<T> type) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
        }
        return null;
    }
}
