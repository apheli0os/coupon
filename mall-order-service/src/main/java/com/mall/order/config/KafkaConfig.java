package com.mall.order.config;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.PurchaseGroups;
import com.mall.order.consumer.KafkaDurableOrderConsumer;
import com.mall.order.service.SeckillOrderBatchFailure;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.ArrayList;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

/** Kafka 基础设施：启动时按环境副本数声明 topic，业务消费失败重试耗尽后投递 DLQ，DLQ 使用独立无递归工厂 */
@Slf4j
@Configuration
public class KafkaConfig {

    private static final String DURABLE_FETCH_MIN_BYTES = "4096";
    private static final String DURABLE_FETCH_WAIT_METRIC = "mall.order.kafka_durable.listener_fetch_wait_ms";
    private static final String DURABLE_CONCURRENCY_METRIC = "mall.order.kafka_durable.listener_concurrency";
    private static final String GROUP_OFFSETS_METRIC = "mall.order.kafka_durable.group_offsets";
    private static final long OFFSET_INTERVAL_MS = 100;
    private static final int MAX_IDLE_FETCH_WAIT_MS = 2500;

    @Value("${mall.kafka.topic.partitions:8}")
    private int partitions = 8;

    @Value("${mall.kafka.topic.replicas:1}")
    private int replicas;

    @Value("${mall.order.kafka-durable.batch-enabled:false}")
    private boolean orderedBatches;

    @Value("${mall.order.kafka-durable.group-offsets:false}")
    private boolean groupOffsets;

    @Bean
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public KafkaDurableOrderConsumer.Dispatcher durableDispatcher(KafkaDurableOrderConsumer consumer, MeterRegistry registry,
            @Value("${mall.order.kafka-durable.segment-limit:16}") int segmentLimit) {
        if (!orderedBatches && segmentLimit != KafkaDurableOrderConsumer.DEFAULT_SEGMENT_SIZE) {
            throw new IllegalArgumentException("Kafka durable segment-limit requires ordered batches");
        }
        return orderedBatches ? new KafkaDurableOrderConsumer.OrderedBatch(consumer, registry, segmentLimit)
                : new KafkaDurableOrderConsumer.Single(consumer);
    }

    @Bean
    public PurchaseGroups purchaseGroups(@Value("${mall.kafka.hot-peer:false}") boolean peer) {
        return new PurchaseGroups(peer);
    }

    @Bean
    public KafkaAdmin.NewTopics durableTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_ORDER).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(OrderFailureProtocol.RETRY_TOPIC).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(OrderFailureProtocol.RETRY_DLQ).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_CREATED).partitions(partitions).replicas(replicas).build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_CANCEL).partitions(partitions).replicas(replicas).build());
    }

    @Bean
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public KafkaAdmin.NewTopics kafkaDurableTopics(
            @Value("${mall.seckill.kafka-durable.topic:" + CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER + "}") String topic,
            @Value("${mall.seckill.kafka-durable.cancel-topic:" + CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL + "}") String cancelTopic,
            @Value("${mall.seckill.kafka-durable.min-replication-factor:3}") int minReplicationFactor,
            @Value("${mall.seckill.kafka-durable.min-in-sync-replicas:2}") int minInSyncReplicas,
            @Value("${mall.seckill.kafka-durable.enforce-topic-protection:true}") boolean enforceTopicProtection) {
        CommonConstant.requireKafkaDurableTopics(topic, cancelTopic);
        if (!enforceTopicProtection) {
            throw new IllegalArgumentException("Kafka durable mode cannot disable topic protection");
        }
        if (minReplicationFactor < 3 || minInSyncReplicas < 2 || minInSyncReplicas > minReplicationFactor) {
            throw new IllegalArgumentException(
                    "Kafka durable mode requires minReplicationFactor >= 3 and minInSyncReplicas >= 2");
        }
        int durableReplicas = Math.max(replicas, minReplicationFactor);
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER)
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(minInSyncReplicas))
                        .config("unclean.leader.election.enable", "false")
                        .build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER_DLQ)
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(minInSyncReplicas))
                        .config("unclean.leader.election.enable", "false")
                        .build(),
                TopicBuilder.name(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL)
                        .partitions(partitions)
                        .replicas(durableReplicas)
                        .config("min.insync.replicas", Integer.toString(minInSyncReplicas))
                        .config("unclean.leader.election.enable", "false")
                        .build());
    }

    @Bean
    public NewTopic seckillTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_SECKILL)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic seckillDlqTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_SECKILL_DLQ)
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
    public NewTopic orderPaidTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_ORDER_PAID)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    /**
     * 5 次重试后转入 seckill-topic.DLQ，由 DLQ 监听器告警，避免坏消息阻塞分区。
     * 用 Spring Boot 的 Configurer 保留自动配置的 ack-mode/deserializer 等属性。
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            KafkaTemplate<String, Object> kafkaTemplate) {
        return orderListenerFactory(consumerFactory, configurer, kafkaTemplate);
    }

    @Bean
    @ConditionalOnProperty(name = "mall.seckill.admission.mode", havingValue = "redis-kafka-durable")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaDurableOrderListenerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            @Value("${mall.order.kafka-durable.fetch-wait-ms:0}") int fetchWaitMs,
            @Value("${mall.order.kafka-durable.concurrency:0}") int durableConcurrency,
            MeterRegistry registry) {
        if (fetchWaitMs < 0 || fetchWaitMs > 100) {
            throw new IllegalArgumentException("Kafka durable fetch-wait-ms must be between 0 and 100");
        }
        if (durableConcurrency < 0 || durableConcurrency > partitions) {
            throw new IllegalArgumentException("Kafka durable concurrency must be between 0 and topic partitions");
        }
        if (fetchWaitMs != 0 && !orderedBatches) {
            throw new IllegalArgumentException("Kafka durable fetch-wait-ms requires ordered batches");
        }
        if (groupOffsets && !orderedBatches) {
            throw new IllegalArgumentException("Kafka durable group-offsets requires ordered batches");
        }
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        if (durableConcurrency > 0) {
            factory.setConcurrency(durableConcurrency);
        }
        factory.setBatchListener(orderedBatches);
        ContainerProperties properties = factory.getContainerProperties();
        properties.setAckMode(orderedBatches ? ContainerProperties.AckMode.BATCH : ContainerProperties.AckMode.RECORD);
        if (orderedBatches) {
            properties.setSubBatchPerPartition(true);
        }
        var effectiveFetchWait = new AtomicInteger(-1);
        var effectiveGrouping = new AtomicInteger(-1);
        var effectiveConcurrency = new AtomicInteger(-1);
        factory.setContainerCustomizer(container -> {
            var listener = container.getContainerProperties();
            var overrides = (Properties) listener.getKafkaConsumerProperties().clone();
            overrides.setProperty("enable.auto.commit", "false");
            overrides.setProperty("value.deserializer", ErrorHandlingDeserializer.class.getName());
            overrides.setProperty(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
            boolean orderedDurable = orderedBatches && isDurableOrderListener(listener);
            if (orderedDurable && fetchWaitMs != 0) {
                overrides.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, DURABLE_FETCH_MIN_BYTES);
                overrides.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, Integer.toString(fetchWaitMs));
            }
            listener.setKafkaConsumerProperties(overrides);
            if (orderedDurable) {
                if (groupOffsets) {
                    listener.setSyncCommits(true);
                    listener.setAckMode(ContainerProperties.AckMode.COUNT_TIME);
                    listener.setAckCount(2);
                    listener.setAckTime(OFFSET_INTERVAL_MS);
                    listener.setPollTimeout(Math.min(listener.getPollTimeout(), OFFSET_INTERVAL_MS));
                }
                int appliedWait = appliedFetchWait(listener.getKafkaConsumerProperties(), fetchWaitMs);
                recordSetting(registry, DURABLE_FETCH_WAIT_METRIC, effectiveFetchWait, appliedWait);
                recordSetting(registry, GROUP_OFFSETS_METRIC, effectiveGrouping,
                        listener.getAckMode() == ContainerProperties.AckMode.COUNT_TIME ? 1 : 0);
                recordSetting(registry, DURABLE_CONCURRENCY_METRIC, effectiveConcurrency,
                        durableConcurrency > 0 ? durableConcurrency : container.getConcurrency());
            }
        });
        factory.setCommonErrorHandler(new DurableOrderErrorHandler());
        return factory;
    }

    private static final class DurableOrderErrorHandler extends DefaultErrorHandler {
        private DurableOrderErrorHandler() {
            super((record, failure) -> {
                throw new IllegalStateException("Kafka durable record requires a persistent outcome", failure);
            }, new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
            setClassifications(Map.of(), true);
            setAckAfterHandle(false);
        }

        @Override
        public void handleBatch(Exception failure, ConsumerRecords<?, ?> records, Consumer<?, ?> consumer,
                MessageListenerContainer container, Runnable invokeListener) {
            if (container.getContainerProperties().getAckMode() != ContainerProperties.AckMode.COUNT_TIME || records.isEmpty()) {
                super.handleBatch(failure, records, consumer, container, invokeListener);
                return;
            }
            var batch = new ArrayList<ConsumerRecord<?, ?>>(records.count());
            records.forEach(batch::add);
            int index = firstUnconfirmed(failure, batch.size());
            handleRemaining(failure, batch.subList(index, batch.size()), consumer, container);
        }

        private static int firstUnconfirmed(Throwable failure, int size) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof BatchListenerFailedException batch) {
                    int index = batch.getIndex();
                    return index >= 0 && index < size ? index : 0;
                }
            }
            return 0;
        }
    }

    private static void recordSetting(MeterRegistry registry, String name, AtomicInteger setting, int value) {
        if (setting.compareAndSet(-1, value)) {
            try {
                registry.gauge(name, setting);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static boolean isDurableOrderListener(ContainerProperties properties) {
        var topics = properties.getTopics();
        return CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER.equals(properties.getGroupId())
                && topics != null && topics.length == 1 && CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER.equals(topics[0]);
    }

    private static int appliedFetchWait(Properties overrides, int requested) {
        if (requested == 0) {
            return 0;
        }
        var actual = overrides.getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG);
        if (!Integer.toString(requested).equals(actual)
                || !DURABLE_FETCH_MIN_BYTES.equals(overrides.getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG))) {
            throw new IllegalStateException("Kafka durable listener fetch overrides do not match the requested policy");
        }
        return Integer.parseInt(actual);
    }

    @Bean("seckillBatchListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> seckillBatchListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            KafkaTemplate<String, Object> kafkaTemplate) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                orderListenerFactory(consumerFactory, configurer, kafkaTemplate);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    private ConcurrentKafkaListenerContainerFactory<Object, Object> orderListenerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            KafkaTemplate<String, Object> kafkaTemplate) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLQ", record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setHeadersFunction((record, failure) -> new RecordHeaders()
                .add(OrderFailureProtocol.NAME, OrderFailureProtocol.encode(recordFailure(failure))));
        factory.setCommonErrorHandler(new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 5)));
        return factory;
    }

    static boolean recordFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof BatchListenerFailedException batch) {
                return SeckillOrderBatchFailure.isRecordFailure(batch.getCause());
            }
        }
        return false;
    }

    /**
     * DLQ 专用容器工厂：不挂载 DeadLetterPublishingRecoverer，仅记录告警并跳过坏消息，
     * 彻底避免 DLQ 消费异常时递归投递到 *.DLQ.DLQ。
     */
    @Bean("dlqKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<Object, Object> dlqKafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            @Value("${mall.order.kafka.dlq-concurrency:0}") int dlqConcurrency,
            @Value("${mall.order.kafka.idle-fetch-wait-ms:0}") int idleFetchWaitMs) {
        if (dlqConcurrency < 0) {
            throw new IllegalArgumentException("Kafka DLQ concurrency must be non-negative");
        }
        if (idleFetchWaitMs < 0 || idleFetchWaitMs > MAX_IDLE_FETCH_WAIT_MS) {
            throw new IllegalArgumentException("Kafka idle fetch wait must be 0..2500 ms");
        }
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        if (dlqConcurrency > 0) {
            factory.setConcurrency(dlqConcurrency);
        }
        if (idleFetchWaitMs > 0) {
            factory.setContainerCustomizer(container -> {
                var listener = container.getContainerProperties();
                var overrides = (Properties) listener.getKafkaConsumerProperties().clone();
                overrides.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
                overrides.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, Integer.toString(idleFetchWaitMs));
                listener.setKafkaConsumerProperties(overrides);
            });
        }
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, ex) -> log.error("[DLQ-SKIP] DLQ 消息处理/反序列化异常，已跳过避免递归死信 topic={} partition={} offset={}",
                        record.topic(), record.partition(), record.offset(), ex),
                new FixedBackOff(0L, 0L));
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
