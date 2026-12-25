package com.mall.order.config;

import com.mall.common.message.PaymentCapturedMessage;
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
            @Value("${mall.order.payment.merchant-batch-size:1}") int batchSize, MeterRegistry registry) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(true);
        boolean merge = mergePoll && batchSize > 1;
        registry.gauge("mall.order.payment.merchant.poll.merge.enabled", merge ? 1 : 0);
        factory.setContainerCustomizer(container -> configurePosting(container.getContainerProperties(), merge));
        var errors = new DefaultErrorHandler((record, failure) -> {
            throw new IllegalStateException("Merchant delivery requires durable evidence", failure);
        }, new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        errors.setClassifications(Map.of(), true);
        factory.setCommonErrorHandler(errors);
        return factory;
    }

    private static void configurePosting(ContainerProperties settings, boolean merge) {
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
        settings.setKafkaConsumerProperties(overrides);
    }
}
