package com.mall.coupon.config;

import com.mall.common.constants.CommonConstant;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** 启动时声明领券 topic：副本数按环境可配（单节点默认 1，HA 集群配 3 以满足 min.insync.replicas=2） */
@Configuration
public class KafkaTopicConfig {

    @Value("${mall.kafka.topic.partitions:8}")
    private int partitions;

    @Value("${mall.kafka.topic.replicas:1}")
    private int replicas;

    @Value("${mall.kafka.refund.partitions:${mall.kafka.topic.partitions:8}}")
    private int refundPartitions;

    @Value("${mall.kafka.refund.dlq.retention-ms:2592000000}")
    private long refundDlqRetention;

    @Value("${mall.kafka.refund.dlq.max-message-bytes:2097152}")
    private int refundDlqMaxMessageBytes;

    @Bean
    public NewTopic durableCancelTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_DURABLE_CANCEL).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    public NewTopic couponClaimTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_COUPON_CLAIM)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic couponIssueTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_COUPON_ISSUE)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = "mall.coupon.issue.credited-events.enabled", havingValue = "true")
    public NewTopic couponCreditedTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_COUPON_CREDITED)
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
    public NewTopic orderRefundedTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_ORDER_REFUNDED).partitions(refundPartitions).replicas(replicas).build();
    }

    @Bean
    public NewTopic orderRefundedCouponDlqTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_COUPON_ORDER_REFUNDED_DLQ)
                .partitions(refundPartitions).replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(refundDlqRetention))
                .config(TopicConfig.RETENTION_BYTES_CONFIG, "-1")
                .config(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, Integer.toString(refundDlqMaxMessageBytes))
                .build();
    }

    @Bean
    public NewTopic orderPaidTopic() {
        return TopicBuilder.name(CommonConstant.MQ_TOPIC_ORDER_PAID)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
}
