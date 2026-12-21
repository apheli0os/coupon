package com.mall.seckill.config;

import com.mall.common.constants.CommonConstant;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("mall.seckill.kafka-durable")
public record KafkaDurableProperties(
        @DefaultValue(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER) String topic,
        @DefaultValue(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL) String cancelTopic,
        @DefaultValue("3") int minReplicationFactor,
        @DefaultValue("2") int minInSyncReplicas,
        @DefaultValue("3s") Duration ackTimeout,
        @DefaultValue("2s") Duration protectionPollInterval,
        @DefaultValue("10s") Duration protectionStaleAfter,
        @DefaultValue("true") boolean enforceTopicProtection) {

    public static final int REQUIRED_MIN_REPLICATION_FACTOR = 3;
    public static final int REQUIRED_MIN_IN_SYNC_REPLICAS = 2;

    @ConstructorBinding
    public KafkaDurableProperties {
        if (topic == null || topic.isBlank() || cancelTopic == null || cancelTopic.isBlank()) {
            throw new IllegalArgumentException("Kafka durable topics must be configured");
        }
        topic = topic.trim();
        cancelTopic = cancelTopic.trim();
        if (!CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER.equals(topic)) {
            throw new IllegalArgumentException(
                    "Kafka durable order topic must match listener topic: " + CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER);
        }
        if (!CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL.equals(cancelTopic)) {
            throw new IllegalArgumentException(
                    "Kafka durable cancel topic must match listener topic: " + CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL);
        }
        if (!enforceTopicProtection) {
            throw new IllegalArgumentException("Kafka durable mode cannot disable topic protection");
        }
        if (minReplicationFactor < REQUIRED_MIN_REPLICATION_FACTOR
                || minInSyncReplicas < REQUIRED_MIN_IN_SYNC_REPLICAS
                || minInSyncReplicas > minReplicationFactor) {
            throw new IllegalArgumentException(
                    "Kafka durable mode requires minReplicationFactor >= 3 and minInSyncReplicas >= 2");
        }
        if (ackTimeout == null || ackTimeout.isZero() || ackTimeout.isNegative()) {
            throw new IllegalArgumentException("Kafka durable ackTimeout must be positive");
        }
        if (protectionPollInterval == null || protectionPollInterval.isZero() || protectionPollInterval.isNegative()) {
            throw new IllegalArgumentException("Kafka durable protectionPollInterval must be positive");
        }
        if (protectionStaleAfter == null || protectionStaleAfter.isZero() || protectionStaleAfter.isNegative()) {
            throw new IllegalArgumentException("Kafka durable protectionStaleAfter must be positive");
        }
    }

    public static KafkaDurableProperties defaults() {
        return new KafkaDurableProperties(
                CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER,
                CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL,
                REQUIRED_MIN_REPLICATION_FACTOR,
                REQUIRED_MIN_IN_SYNC_REPLICAS,
                Duration.ofSeconds(3),
                Duration.ofSeconds(2),
                Duration.ofSeconds(10),
                true);
    }
}
