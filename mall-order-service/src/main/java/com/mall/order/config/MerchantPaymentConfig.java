package com.mall.order.config;

import com.mall.common.message.PaymentCapturedMessage;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;
import java.util.Properties;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "mall.order.payment.async-posting", havingValue = "true")
public class MerchantPaymentConfig {
    private static final int MERCHANT_FETCH_MIN_BYTES = 4096;
    private static final int MAX_FETCH_WAIT_MS = 100;

    @Bean
    public NewTopic paymentCapturedTopic(@Value("${mall.kafka.topic.partitions:8}") int partitions,
                                         @Value("${mall.kafka.topic.replicas:1}") int replicas) {
        return TopicBuilder.name(PaymentCapturedMessage.TOPIC).partitions(partitions).replicas(replicas)
                .config("min.insync.replicas", replicas >= 3 ? "2" : "1")
                .config("unclean.leader.election.enable", "false").build();
    }

    @Bean
    public NewTopic paymentQuarantineTopic(@Value("${mall.kafka.topic.partitions:8}") int partitions,
                                           @Value("${mall.kafka.topic.replicas:1}") int replicas) {
        return TopicBuilder.name(PaymentCapturedMessage.QUARANTINE).partitions(partitions).replicas(replicas)
                .config("min.insync.replicas", replicas >= 3 ? "2" : "1")
                .config("unclean.leader.election.enable", "false").config("cleanup.policy", "compact").build();
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> merchantPaymentListenerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            @Value("${mall.order.payment.merchant-merge-poll:false}") boolean mergePoll,
            @Value("${mall.order.payment.merchant-batch-size:1}") int batchSize,
            @Value("${mall.order.payment.merchant-fetch-wait-ms:0}") int fetchWaitMs,
            MeterRegistry registry) {
        boolean merge = mergePoll && batchSize > 1;
        if (fetchWaitMs < 0 || fetchWaitMs > MAX_FETCH_WAIT_MS) {
            throw new IllegalArgumentException(
                    "Merchant payment fetch-wait-ms must be between 0 and " + MAX_FETCH_WAIT_MS);
        }
        if (fetchWaitMs > 0 && !merge) {
            throw new IllegalArgumentException(
                    "Merchant payment fetch-wait-ms requires merge-poll and batch-size > 1");
        }
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(true);
        int fetchMinBytes = fetchWaitMs > 0 ? MERCHANT_FETCH_MIN_BYTES : 0;
        registry.gauge("mall.order.payment.merchant.poll.merge.enabled", merge ? 1 : 0);
        Gauge.builder("mall.order.payment.merchant.fetch.wait.ms", () -> fetchWaitMs)
                .strongReference(true).register(registry);
        Gauge.builder("mall.order.payment.merchant.fetch.min.bytes", () -> fetchMinBytes)
                .strongReference(true).register(registry);
        factory.setContainerCustomizer(container ->
                configurePosting(container.getContainerProperties(), merge, fetchWaitMs));
        var errors = new DefaultErrorHandler((record, failure) -> {
            throw new IllegalStateException("Merchant delivery requires durable evidence", failure);
        }, new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        errors.setClassifications(Map.of(), true);
        factory.setCommonErrorHandler(errors);
        return factory;
    }

    private static void configurePosting(ContainerProperties settings, boolean merge, int fetchWaitMs) {
        settings.setAckMode(ContainerProperties.AckMode.BATCH);
        settings.setSyncCommits(true);
        settings.setSubBatchPerPartition(!merge);
        Properties overrides = (Properties) settings.getKafkaConsumerProperties().clone();
        overrides.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        overrides.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "64");
        overrides.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class.getName());
        overrides.setProperty(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
        overrides.setProperty(JsonDeserializer.USE_TYPE_INFO_HEADERS, "false");
        overrides.setProperty(JsonDeserializer.VALUE_DEFAULT_TYPE, PaymentCapturedMessage.class.getName());
        if (fetchWaitMs > 0) {
            overrides.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, Integer.toString(MERCHANT_FETCH_MIN_BYTES));
            overrides.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, Integer.toString(fetchWaitMs));
        }
        settings.setKafkaConsumerProperties(overrides);
    }
}
