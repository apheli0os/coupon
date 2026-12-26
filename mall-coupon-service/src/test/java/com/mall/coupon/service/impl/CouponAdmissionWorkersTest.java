package com.mall.coupon.service.impl;

import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.controller.CouponAsyncAdmissionController;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponAdmissionWorkersTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueMetrics operations = new CouponIssueMetrics(registry);
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final KafkaTemplate<String, Object> kafka = mock();
    private final CouponAdmissionWorkers workers = new CouponAdmissionWorkers(1, 4, registry);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final Request first = new Request(1, "A", "one");
    private final Request second = new Request(2, "B", "two");

    @AfterEach
    void close() {
        resume.countDown();
        workers.close();
        registry.close();
        UserContext.clear();
        MDC.remove(CommonConstant.MDC_TRACE_ID);
    }

    private CouponIssueBatcher batcher(long wait) {
        var batcher = new CouponIssueBatcher(ledger, operations, 2, 3, wait);
        batcher.configureWorkers(workers);
        return batcher;
    }

    private Acceptance decision(Request request, boolean created) {
        var issue = new CouponIssue(request.buyer() + 100, 44, request.buyer(), null, request.key(), 1, "{}",
                request.traceId(), 0, false);
        return new Acceptance(issue, created);
    }

    private void holdLeader() {
        when(ledger.acceptBucket(44, 0, first)).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(10, TimeUnit.SECONDS));
            return decision(first, false);
        });
    }

    private CompletableFuture<Acceptance> submit(CouponIssueBatcher batcher, long template, Request request) {
        MDC.put(CommonConstant.MDC_TRACE_ID, request.traceId());
        return batcher.submit(template, request.buyer(), request.key(), CouponClaimThrottledException::new)
                .toCompletableFuture();
    }

    @Test
    void timedOutFollowersAndScheduledHeadsNeverWriteAndRunningLeaderKeepsItsOutcome() throws Exception {
        var batcher = batcher(150);
        holdLeader();
        var leader = submit(batcher, 44, first);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var follower = submit(batcher, 44, second);
        var other = submit(batcher, 66, second);
        for (var pending : List.of(follower, other)) {
            var failure = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
            assertInstanceOf(CouponClaimThrottledException.class, failure.getCause());
        }
        assertFalse(leader.isDone());
        assertEquals(1, batcher.inflight());
        resume.countDown();
        assertEquals(decision(first, false), leader.get(5, TimeUnit.SECONDS));
        workers.close();
        verify(ledger, never()).acceptBucket(66, 0, second);
        verify(ledger, never()).acceptBucket(44, 0, second);
        verify(ledger, never()).acceptBatch(anyLong(), any());
        assertEquals(0, batcher.activeLaneCount());
        assertEquals(0, batcher.inflight());
    }

    @Test
    void mixedRequestsShareOneLimitAndEachOutcomeIsBoundToItsOriginalCaller() throws Exception {
        var batcher = batcher(5000);
        holdLeader();
        var retry = new Request(2, "B", "retry");
        when(ledger.acceptBatch(44, List.of(second, retry))).thenReturn(List.of(
                new Outcome(decision(second, true), null), new Outcome(decision(second, false), null)));
        var leader = submit(batcher, 44, first);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var accepted = submit(batcher, 44, second);
        var duplicate = submit(batcher, 44, retry);
        assertThrows(CouponClaimThrottledException.class, () -> batcher.accept(44, 3, "C", CouponClaimThrottledException::new));
        resume.countDown();
        assertEquals(decision(first, false), leader.get(5, TimeUnit.SECONDS));
        assertEquals(decision(second, true), accepted.get(5, TimeUnit.SECONDS));
        assertEquals(decision(second, false), duplicate.get(5, TimeUnit.SECONDS));
        assertEquals(0, batcher.inflight());
        assertEquals(0, batcher.activeLaneCount());
    }

    @Test
    void failureAndMismatchedBucketResultsReleaseAllWorkerAndLaneCapacity() throws Exception {
        var batcher = batcher(5000);
        batcher.configureBucketCount(4);
        when(ledger.acceptBucket(44, 2, second)).thenThrow(new IllegalStateException("rollback"))
                .thenReturn(decision(first, true), decision(second, true));
        for (var type : List.of(IllegalStateException.class, DataIntegrityViolationException.class)) {
            var response = submit(batcher, 44, second);
            assertInstanceOf(type, assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS)).getCause());
        }
        assertEquals(decision(second, true), submit(batcher, 44, second).get(5, TimeUnit.SECONDS));
        workers.close();
        var refused = submit(batcher, 44, first);
        assertInstanceOf(CouponClaimThrottledException.class,
                assertThrows(ExecutionException.class, () -> refused.get(5, TimeUnit.SECONDS)).getCause());
        assertEquals(0, batcher.inflight());
        assertEquals(0, batcher.activeLaneCount());
    }

    @Test
    void sentinelLeaseSurvivesTheHttpThreadAndEndsAfterPersistenceEvenIfObserverCancels() throws Exception {
        var batcher = batcher(5000);
        var service = new CouponIssueRequests(ledger, snapshots, operations, mock(BusinessMetrics.class), kafka, batcher);
        var api = new CouponAsyncAdmissionController(service);
        var previous = FlowRuleManager.getRules();
        var rule = new FlowRule("couponClaim");
        rule.setCount(1);
        rule.setGrade(RuleConstant.FLOW_GRADE_THREAD);
        rule.setLimitApp("default");
        FlowRuleManager.loadRules(List.of(rule));
        try {
            UserContext.set(1L);
            MDC.put(CommonConstant.MDC_TRACE_ID, "one");
            assertThrows(BizException.class, () -> api.request(44, "1", "A"));
            assertThrows(BizException.class, () -> api.request(44, "2", "bad key"));
            verifyNoInteractions(ledger);
            var accepted = decision(first, true);
            var message = new CouponClaimMessage();
            when(ledger.acceptBucket(44, 0, first)).thenAnswer(invocation -> {
                entered.countDown();
                assertTrue(resume.await(10, TimeUnit.SECONDS));
                return accepted;
            }).thenReturn(decision(first, false));
            when(snapshots.decode(accepted.issue())).thenReturn(message);
            when(kafka.send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "101", message))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("lost ack")));
            var request = api.request(44, "2", "A").toCompletableFuture();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertFalse(request.isDone());
            assertTrue(request.cancel(false));
            assertThrows(CouponClaimThrottledException.class, () -> api.request(44, "2", "A"));
            verifyNoInteractions(kafka);
            resume.countDown();
            var barrier = new CountDownLatch(1);
            workers.execute(barrier::countDown);
            assertTrue(barrier.await(5, TimeUnit.SECONDS));
            var receipt = api.request(44, "2", "A").toCompletableFuture().get(5, TimeUnit.SECONDS).getData();
            assertEquals(CouponClaimReceipt.State.PENDING, receipt.state());
            assertEquals("101", receipt.claimId());
            verify(kafka).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "101", message);
            assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
        } finally {
            FlowRuleManager.loadRules(previous);
        }
    }
}
