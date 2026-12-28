package com.mall.coupon.service.impl;

import com.mall.common.constants.CommonConstant;
import com.mall.coupon.domain.model.CouponIssue;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponIssuePartitioningTest {
    private static final String TOPIC = CommonConstant.MQ_TOPIC_COUPON_ISSUE;
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final KafkaTemplate<String, Object> kafka = mock();

    @AfterEach
    void close() {
        meters.close();
    }

    private CouponIssuePartitioning router(int width) {
        return new CouponIssuePartitioning(new CouponTemplateBuckets(mock(), mock(), mock(), mock(), width), kafka, meters);
    }

    private static PartitionInfo info(int partition) {
        return new PartitionInfo(TOPIC, partition, null, new Node[0], new Node[0]);
    }

    private static CouponIssue issue(long template, long buyer, String key) {
        return new CouponIssue(101, template, buyer, null, key, 1, "{}", "trace", 0, false);
    }

    @Test
    void sameTemplateAndBucketStayTogetherAndDifferentBucketsUseEveryPartition() {
        var router = router(8);
        assertNull(router.partition(issue(41, 1, "one")));
        when(kafka.partitionsFor(TOPIC)).thenReturn(IntStream.range(0, 8).mapToObj(CouponIssuePartitioningTest::info).toList());
        var pending = new ArrayDeque<Runnable>();
        router.configure(pending::add);
        router.initialize();
        verifyNoInteractions(kafka);
        assertNull(router.partition(issue(41, 1, "first")));
        pending.remove().run();
        var partitions = new HashSet<Integer>();
        for (int buyer = 1; buyer <= 8; buyer++) {
            int selected = router.partition(issue(Long.MAX_VALUE, buyer, "first"));
            partitions.add(selected);
            assertEquals(selected, router.partition(issue(Long.MAX_VALUE, buyer + 8L, "second")).intValue());
            assertEquals(buyer % 8, router.partition(issue(8, buyer, "other")).intValue());
        }
        assertEquals(8, partitions.size());
        assertNull(router.partition(issue(41, 1, "!legacy")));
        assertNull(router.partition(issue(41, 1, null)));
        assertEquals(24, meters.get("mall.coupon.issue.partition.routed").counter().count());
        assertEquals(1, meters.get("mall.coupon.issue.partition.enabled").gauge().value());
    }

    @Test
    void groupsAdjacentPartitionsByQuotaAndSpreadsBuyersWithoutChangingTheirBucket() {
        var buckets = new CouponTemplateBuckets(mock(), mock(), mock(), mock(), 2);
        var router = new CouponIssuePartitioning(buckets, kafka, meters, 4);
        when(kafka.partitionsFor(TOPIC)).thenReturn(IntStream.range(0, 8).mapToObj(CouponIssuePartitioningTest::info).toList());
        router.checkTopic();
        for (long template : List.of(40L, 41L, Long.MAX_VALUE)) {
            var used = new HashSet<Integer>();
            for (int buyer = 1; buyer <= 8; buyer++) {
                int selected = router.partition(issue(template, buyer, "a"));
                used.add(selected);
                assertEquals((Math.floorMod(template, 2) + buckets.bucketOf(buyer)) % 2, selected / 4);
                assertEquals(selected, router.partition(issue(template, buyer, "b")).intValue());
                assertEquals(selected, router.partition(issue(template, buyer + 8, "c")).intValue());
            }
            assertEquals(8, used.size());
        }
        assertNull(router.partition(issue(41L, 1L, "!legacy")));
        assertEquals(4.0, meters.get("mall.coupon.issue.partition.span").gauge().value());
        assertEquals(72, meters.get("mall.coupon.issue.partition.routed").counter().count());
    }

    @Test
    void incompatibleSpanIsNotSilentlyRoutedToTheWrongPartitionBlock() {
        var buckets = new CouponTemplateBuckets(mock(), mock(), mock(), mock(), 2);
        assertThrows(IllegalArgumentException.class, () -> new CouponIssuePartitioning(buckets, kafka, meters, 0));
        assertThrows(IllegalArgumentException.class, () -> new CouponIssuePartitioning(buckets, kafka, meters, Integer.MAX_VALUE));
        var router = new CouponIssuePartitioning(buckets, kafka, meters, 4);
        when(kafka.partitionsFor(TOPIC)).thenReturn(List.of(info(0), info(1)));
        router.checkTopic();
        assertNull(router.partition(issue(41L, 1L, "a")));
        assertEquals(0.0, meters.get("mall.coupon.issue.partition.enabled").gauge().value());
    }

    @Test
    void singleBucketDoesNotContactKafkaForMetadata() {
        var router = router(1);
        router.checkTopic();
        assertNull(router.partition(issue(41, 1, "first")));
        verifyNoInteractions(kafka);
    }

    @Test
    void absentOrRejectedStartupExecutorLeavesTheOrdinarySendAvailable() {
        var router = router(8);
        router.initialize();
        router.configure(task -> {
            throw new java.util.concurrent.RejectedExecutionException();
        });
        router.initialize();
        assertNull(router.partition(issue(41, 1, "first")));
        verifyNoInteractions(kafka);
    }

    @Test
    void staleIncompleteOrUnavailableTopicUsesOrdinaryProducer() {
        var router = router(2);
        var request = issue(41, 1, "first");
        when(kafka.partitionsFor(TOPIC)).thenReturn(List.of(info(1), info(0)))
                .thenReturn(List.of(info(0))).thenReturn(List.of(info(0), info(0)))
                .thenReturn(List.of(info(1), info(2))).thenThrow(new IllegalStateException("offline"));
        router.checkTopic();
        assertEquals(0, router.partition(request).intValue());
        for (int index = 0; index < 4; index++) {
            router.checkTopic();
            assertNull(router.partition(request));
            assertEquals(0, meters.get("mall.coupon.issue.partition.enabled").gauge().value());
        }
    }
}
