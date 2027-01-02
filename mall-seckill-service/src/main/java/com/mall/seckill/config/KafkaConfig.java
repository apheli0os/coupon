package com.mall.seckill.config;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.PurchaseGroups;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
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
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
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
    public PurchaseGroups purchaseGroups(@Value("${mall.kafka.hot-peer:false}") boolean peer) {
        return new PurchaseGroups(peer);
    }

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

    @Bean("kafkaDurableKafkaTemplate")
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public KafkaTemplate<String, Object> kafkaDurableKafkaTemplate(
            ProducerFactory<String, Object> producers,
            KafkaDurableProperties durableProperties) {
        int ackMs = Math.toIntExact(Math.max(500L, durableProperties.ackTimeout().toMillis()));
        int deliveryMs = Math.max(ackMs + 500, ackMs * 2);
        return new KafkaTemplate<>(producers, Map.of(
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5,
                ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, ackMs,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryMs,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, Math.min(2000, ackMs)));
    }

    @Bean
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public KafkaAdmin.NewTopics kafkaDurableTopics(KafkaDurableProperties durableProperties) {
        int durableReplicas = Math.max(replicas,
                Math.max(KafkaDurableProperties.REQUIRED_MIN_REPLICATION_FACTOR, durableProperties.minReplicationFactor()));
        int durableMinIsr = Math.max(KafkaDurableProperties.REQUIRED_MIN_IN_SYNC_REPLICAS, durableProperties.minInSyncReplicas());
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(durableProperties.topic())
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(durableMinIsr))
                        .config("unclean.leader.election.enable", "false")
                        .build(),
                TopicBuilder.name(durableProperties.topic() + ".DLQ")
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(durableMinIsr))
                        .config("unclean.leader.election.enable", "false")
                        .build(),
                TopicBuilder.name(durableProperties.cancelTopic() + ".DLQ")
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(durableMinIsr))
                        .config("unclean.leader.election.enable", "false")
                        .build(),
                TopicBuilder.name(durableProperties.cancelTopic())
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(durableMinIsr))
                        .config("unclean.leader.election.enable", "false")
                        .build());
    }

    @Bean
    public KafkaAdmin.NewTopics durableTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_ORDER).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(OrderFailureProtocol.RETRY_TOPIC).partitions(partitions).replicas(replicas).build(),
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

    @Bean
    public SoldConsumerHealthIndicator soldConsumerHealthIndicator(PurchaseGroups groups) {
        return new SoldConsumerHealthIndicator(groups.sales());
    }

    @Bean("kafkaDurableCancelListenerFactory")
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaDurableCancelListenerFactory(
            @Qualifier("kafkaDurableKafkaTemplate") KafkaTemplate<String, Object> publisher,
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            @Value("${mall.seckill.kafka.cancel-concurrency:0}") int cancelConcurrency) {
        if (cancelConcurrency < 0) {
            throw new IllegalArgumentException("Kafka cancel concurrency must be non-negative");
        }
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        if (cancelConcurrency > 0) {
            factory.setConcurrency(cancelConcurrency);
        }
        factory.setBatchListener(false);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        var recoverer = new DeadLetterPublishingRecoverer(publisher,
                (record, ex) -> new TopicPartition(record.topic() + ".DLQ", record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        factory.setCommonErrorHandler(new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3)));
        return factory;
    }

    @Bean("soldBatchListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> soldBatchListenerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, SoldConsumerHealthIndicator readiness) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setConsumerRebalanceListener(readiness);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        // 批量监听器必须用 BATCH ack 模式；全局 ack-mode=record 与 batch listener 冲突会在启动时抛
        // IllegalStateException: Cannot use AckMode.RECORD with a batch listener
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }
}
