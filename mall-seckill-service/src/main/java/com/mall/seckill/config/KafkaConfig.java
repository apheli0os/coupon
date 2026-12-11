package com.mall.seckill.config;

import com.mall.common.constants.CommonConstant;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/** 秒杀服务 Kafka 配置：副本数参数化适配单机与 HA 集群，并为销量计数提供批量消费工厂 */
@Configuration
public class KafkaConfig {

    @Value("${mall.kafka.topic.partitions:8}")
    private int partitions;

    @Value("${mall.kafka.topic.replicas:1}")
    private int replicas;

    @Bean
    @Primary
    @SuppressWarnings("unchecked")
    public KafkaTemplate<String, Object> kafkaTemplate(KafkaAutoConfiguration kafka, ProducerFactory<Object, Object> producers,
            ProducerListener<Object, Object> listener, ObjectProvider<RecordMessageConverter> converters) {
        return (KafkaTemplate<String, Object>) kafka.kafkaTemplate(producers, listener, converters);
    }

    @Bean("durableOrderKafkaTemplate")
    public KafkaTemplate<String, Object> durableOrderKafkaTemplate(ProducerFactory<String, Object> producers) {
        return new KafkaTemplate<>(producers, Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 300));
    }

    @Bean
    public KafkaAdmin.NewTopics durableTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_ORDER).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_CREATED).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_CANCEL).partitions(partitions).replicas(replicas).build());
    }

    @Bean
    public NewTopic seckillTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_SECKILL)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic seckillOrderCreatedTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic seckillCancelTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_SECKILL_CANCEL)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    /** 销量累加专用批量监听工厂：同活动多单内存聚合后一次 UPDATE DB */
    @Bean("soldBatchListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> soldBatchListenerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(true);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        // 批量监听器必须用 BATCH ack 模式；全局 ack-mode=record 与 batch listener 冲突会在启动时抛
        // IllegalStateException: Cannot use AckMode.RECORD with a batch listener
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }
}
