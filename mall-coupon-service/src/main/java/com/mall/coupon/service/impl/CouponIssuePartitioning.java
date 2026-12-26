package com.mall.coupon.service.impl;

import com.mall.common.constants.CommonConstant;
import com.mall.coupon.domain.model.CouponIssue;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.PartitionInfo;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Executor;

@Component
@Slf4j
@ConditionalOnProperty(name = "mall.coupon.issue.partition-by-bucket", havingValue = "true")
final class CouponIssuePartitioning {
    private final CouponTemplateBuckets buckets;
    private final KafkaTemplate<String, Object> kafka;
    private final Counter routed;
    private Executor workers;
    private volatile boolean ready;

    CouponIssuePartitioning(CouponTemplateBuckets buckets, KafkaTemplate<String, Object> kafka, MeterRegistry registry) {
        this.buckets = buckets;
        this.kafka = kafka;
        routed = registry.counter("mall.coupon.issue.partition.routed");
        registry.gauge("mall.coupon.issue.partition.enabled", this, instance -> instance.ready ? 1 : 0);
    }

    @Autowired(required = false)
    void configure(@Qualifier("applicationTaskExecutor") Executor executor) {
        workers = executor;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void initialize() {
        if (workers == null || !buckets.enabled()) {
            return;
        }
        try {
            workers.execute(this::checkTopic);
        } catch (RuntimeException unavailable) {
            log.warn("Coupon partition discovery deferred, keeping default partitioning");
        }
    }

    void checkTopic() {
        ready = false;
        if (!buckets.enabled()) {
            return;
        }
        try {
            ready = matches(kafka.partitionsFor(CommonConstant.MQ_TOPIC_COUPON_ISSUE), buckets.bucketCount());
            if (!ready) {
                log.warn("Coupon topic differs from bucket count, keeping default partitioning");
            }
        } catch (RuntimeException unavailable) {
            log.warn("Coupon partition metadata unavailable, keeping default partitioning");
        }
    }

    private static boolean matches(List<PartitionInfo> partitions, int width) {
        if (partitions == null || partitions.size() != width) {
            return false;
        }
        var seen = new HashSet<Integer>();
        for (var row : partitions) {
            if (row == null || !CommonConstant.MQ_TOPIC_COUPON_ISSUE.equals(row.topic())
                    || row.partition() < 0 || row.partition() >= width || !seen.add(row.partition())) {
                return false;
            }
        }
        return true;
    }

    Integer partition(CouponIssue issue) {
        if (!ready || issue.requestKey() == null || issue.requestKey().startsWith("!")) {
            return null;
        }
        int width = buckets.bucketCount();
        int offset = Math.floorMod(issue.templateId(), width);
        routed.increment();
        return (offset + buckets.bucketOf(issue.userId())) % width;
    }
}
