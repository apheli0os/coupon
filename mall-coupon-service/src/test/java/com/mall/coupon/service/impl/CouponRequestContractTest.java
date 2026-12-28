package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.CouponService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponRequestContractTest {
    private static final long ID = 1_820_000_000_000_000_123L;
    private final CouponService legacy = mock();
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final BusinessMetrics metrics = mock();
    private final KafkaTemplate<String, Object> kafka = mock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueMetrics operations = new CouponIssueMetrics(registry);
    private final CouponIssueRequests requests = new CouponIssueRequests(ledger, snapshots, operations, metrics, kafka,
            new CouponIssueBatcher(ledger, operations, 32, 128, 2000));
    private final CouponController api = new CouponController(legacy, requests);

    @BeforeEach
    void login() {
        UserContext.set(31L);
    }

    @AfterEach
    void release() {
        UserContext.clear();
        registry.close();
    }

    private static CouponIssue issue(boolean delivered) {
        return new CouponIssue(ID, 44, 31, null, "A", 1, "{}", "original", 0, delivered);
    }

    @Test
    void publishWaitGaugeReadsTheBoundFactoryWithoutCreatingAProducer() {
        ProducerFactory<String, Object> factory = mock();
        when(kafka.getProducerFactory()).thenReturn(factory);
        requests.observeProducer(registry);
        var wait = registry.get("mall.coupon.issue.producer.linger.ms").gauge();
        assertTrue(Double.isNaN(wait.value()));
        when(factory.getConfigurationProperties()).thenReturn(Map.of("linger.ms", "20"));
        assertEquals(20.0, wait.value());
        when(factory.getConfigurationProperties()).thenReturn(Map.of("linger.ms", 5));
        assertEquals(5.0, wait.value());
        when(factory.getConfigurationProperties()).thenThrow(new IllegalStateException());
        assertTrue(Double.isNaN(wait.value()));
        org.mockito.Mockito.verify(factory, org.mockito.Mockito.never()).createProducer();
    }

    @Test
    void originalEndpointRemainsVoidAndKeyedRoutesNeverFallBack() {
        assertNull(api.claim(44L, null, null).getData());
        verify(legacy).claim(44L);
        for (String bad : new String[]{null, "", "a b", "A\nB", "x".repeat(65)}) {
            assertEquals(ResultCode.PARAM_ERROR.getCode(),
                    assertThrows(BizException.class, () -> api.requestCoupon(44L, "2", bad)).getCode());
        }
        assertThrows(BizException.class, () -> api.claim(44L, "2", null));
        assertThrows(BizException.class, () -> api.requestCoupon(44L, "1", "A"));
        assertThrows(BizException.class, () -> api.claim(44L, "3", "A"));
        assertThrows(BizException.class, () -> api.claimReceipt(44L, "1", "A"));
        verifyNoInteractions(ledger, kafka);
    }

    @Test
    void acknowledgementNeverWaitsForThePublisherAndRetryDoesNotQueueASecondSend() throws Exception {
        var original = issue(false);
        var message = new CouponClaimMessage();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var completed = new CountDownLatch(1);
        String key = Long.toString(ID);
        when(ledger.accept(44, 31, "A")).thenReturn(new CouponIssueLedger.Acceptance(original, true),
                new CouponIssueLedger.Acceptance(original, false));
        when(snapshots.decode(original)).thenReturn(message);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, key, message)).thenAnswer(invocation -> {
            assertNull(UserContext.get());
            entered.countDown();
            if (!release.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Send remained blocked");
            }
            completed.countDown();
            return CompletableFuture.failedFuture(new IllegalStateException("Broker unavailable"));
        });
        try (var publisher = new CouponInitialPublisher(2, registry)) {
            requests.configureInitialPublisher(publisher);
            try {
                assertEquals(original.receipt(), requests.accept(44, "A"));
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                assertEquals(original.receipt(), requests.accept(44, "A"));
                assertEquals(1, completed.getCount());
                assertEquals(1, registry.get("mall.coupon.issue.publisher.actions").tag("outcome", "queued").counter().count());
            } finally {
                release.countDown();
            }
        }
        assertEquals(0, completed.getCount());
        verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, key, message);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
    }

    @Test
    void aLostBrokerAcknowledgementCannotRevokeAnIssuedClaimOrPublishItTwiceOnHttpRetry() {
        var pending = issue(false);
        var message = new CouponClaimMessage();
        when(ledger.accept(44, 31, "A")).thenReturn(new CouponIssueLedger.Acceptance(pending, true),
                new CouponIssueLedger.Acceptance(issue(true), false));
        when(snapshots.decode(pending)).thenReturn(message);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(ID), message))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unknown send")));
        var response = api.requestCoupon(44L, "2", "A").getData();
        assertEquals(Long.toString(ID), response.claimId());
        assertEquals(Long.toString(ID), response.userCouponId());
        assertEquals(CouponClaimReceipt.State.PENDING, response.state());
        assertEquals(issue(true).receipt(), api.claim(44L, "2", "A").getData());
        verify(metrics).recordCouponClaim();
        verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(ID), message);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "key_reused").counter().count());
    }

    @Test
    void selectedPartitionKeepsClaimKeyAndSqlReceiptAcrossSendFailureAndReplay() {
        var router = mock(CouponIssuePartitioning.class);
        requests.configurePartitioning(router);
        var pending = issue(false);
        var message = new CouponClaimMessage();
        when(router.partition(pending)).thenReturn(3);
        when(ledger.accept(44, 31, "A")).thenReturn(new CouponIssueLedger.Acceptance(pending, true),
                new CouponIssueLedger.Acceptance(issue(true), false));
        when(snapshots.decode(pending)).thenReturn(message);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, 3, Long.toString(ID), message))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("lost ack")));
        assertEquals(pending.receipt(), requests.accept(44, "A"));
        assertEquals(issue(true).receipt(), requests.accept(44, "A"));
        verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, 3, Long.toString(ID), message);
        verify(router).partition(pending);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
    }

    @Test
    void concurrentRetriesPublishOnlyForTheCreatedRequestAndFullQueueReturns429() throws Exception {
        var batcher = new CouponIssueBatcher(ledger, operations, 2, 3, 10000);
        var service = new CouponIssueRequests(ledger, snapshots, operations, metrics, kafka, batcher);
        var pending = issue(false);
        var message = new CouponClaimMessage();
        var existing = new CouponIssueLedger.Acceptance(pending, false);
        var prior = new CouponIssue(ID - 1, 44, 31, null, "B", 1, "{}", "first", 0, true);
        var created = new CouponIssueLedger.Acceptance(pending, true);
        var releaseFirst = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        when(ledger.accept(44, 31, "B")).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(releaseFirst.await(10, TimeUnit.SECONDS));
            return new CouponIssueLedger.Acceptance(prior, false);
        });
        when(ledger.acceptBatch(44, List.of(new CouponIssueLedger.Request(31, "A", "second"),
                new CouponIssueLedger.Request(31, "A", "third")))).thenReturn(List.of(
                        new CouponIssueLedger.Outcome(created, null), new CouponIssueLedger.Outcome(existing, null)));
        when(snapshots.decode(pending)).thenReturn(message);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(ID), message)).thenAnswer(invocation -> {
            assertEquals("second", MDC.get(CommonConstant.MDC_TRACE_ID));
            return CompletableFuture.completedFuture(null);
        });
        var pool = Executors.newFixedThreadPool(3);
        try {
            var first = pool.submit(() -> claim(service, "B", "first"));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var second = pool.submit(() -> claim(service, "A", "second"));
            await().atMost(Duration.ofSeconds(3)).until(() -> batcher.inflight() == 2);
            var third = pool.submit(() -> claim(service, "A", "third"));
            await().atMost(Duration.ofSeconds(3)).until(() -> batcher.inflight() == 3);
            assertEquals(429, assertThrows(BizException.class, () -> service.acceptUnkeyed(44)).getCode());
            verifyNoInteractions(metrics, kafka);
            releaseFirst.countDown();
            assertEquals(prior.receipt(), first.get(5, TimeUnit.SECONDS));
            assertEquals(pending.receipt(), second.get(5, TimeUnit.SECONDS));
            assertEquals(pending.receipt(), third.get(5, TimeUnit.SECONDS));
            verify(metrics).recordCouponClaim();
            verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(ID), message);
            assertEquals(2, registry.get("mall.coupon.issue.operations").tag("outcome", "key_reused").counter().count());
            assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "throttled").counter().count());
            assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "admission_overflow").counter().count());
            assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "sentinel_rejected").counter().count());
            var sizes = registry.get("mall.coupon.issue.batch.size").tag("phase", "admission").summary();
            assertEquals(2, sizes.count());
            assertEquals(3, sizes.totalAmount());
            assertEquals(3, registry.get("mall.coupon.issue.stage").tag("phase", "admission_queue").timer().count());
        } finally {
            releaseFirst.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private CouponClaimReceipt claim(CouponIssueRequests service, String key, String trace) {
        UserContext.set(31L);
        MDC.put(CommonConstant.MDC_TRACE_ID, trace);
        try {
            return service.accept(44, key);
        } finally {
            MDC.remove(CommonConstant.MDC_TRACE_ID);
            UserContext.clear();
        }
    }

    @Test
    void synchronousDispatchFailureIsRecoveredFromTheOriginalKey() {
        var accepted = issue(false);
        var message = new CouponClaimMessage();
        when(ledger.accept(44, 31, "A")).thenReturn(new CouponIssueLedger.Acceptance(accepted, true));
        when(snapshots.decode(accepted)).thenReturn(message);
        when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, Long.toString(ID), message)).thenThrow(new IllegalStateException("broker down"));
        assertNull(api.claim(44L, "1", "A").getData());
        when(ledger.receipt(44, 31, "A")).thenReturn(accepted.receipt(), issue(true).receipt());
        assertEquals(accepted.receipt(), api.claimReceipt(44L, "2", "A").getData());
        assertEquals(issue(true).receipt(), api.claimReceipt(44L, "2", "A").getData());
        UserContext.set(32L);
        assertNull(api.claimReceipt(44L, "2", "A").getData());
        UserContext.clear();
        assertEquals(401, assertThrows(BizException.class, () -> requests.lookup(44, "A")).getCode());
        assertEquals(429, assertThrows(BizException.class, () -> requests.blocked(44, "A", null)).getCode());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "throttled").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "sentinel_rejected").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "admission_overflow").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "admission_timeout").counter().count());
    }
}
