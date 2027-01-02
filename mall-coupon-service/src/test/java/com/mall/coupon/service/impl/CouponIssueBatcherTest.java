package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueBatcherTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueMetrics metrics = mock();
    private final CouponIssueBatcher batcher = new CouponIssueBatcher(ledger, metrics, 2, 4, 10000);
    private final ExecutorService pool = Executors.newFixedThreadPool(10);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final List<Request> pair = List.of(new Request(2, "B", "trace2"), new Request(3, "C", "trace3"));

    @AfterEach
    void close() throws InterruptedException {
        resume.countDown();
        pool.shutdownNow();
        registry.close();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    private static Acceptance accepted(long buyer) {
        var key = List.of("A", "B", "C", "D", "E").get(Math.toIntExact(buyer - 1));
        return new Acceptance(new CouponIssue(100 + buyer, buyer == 5 ? 55 : 44, buyer, null, key, 1, "{}", "trace" + buyer, 0, false), true);
    }

    private Future<Acceptance> blockFirst() throws InterruptedException {
        when(ledger.accept(44, 1, "A")).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(10, TimeUnit.SECONDS));
            return accepted(1);
        });
        var first = submit(1, "A", false);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        return first;
    }

    private Future<Acceptance> submit(int buyer, String key, boolean interrupt) {
        var future = pool.submit(() -> {
            MDC.put(CommonConstant.MDC_TRACE_ID, "trace" + buyer);
            try {
                if (interrupt) {
                    Thread.currentThread().interrupt();
                }
                var result = batcher.accept(44, buyer, key, CouponClaimThrottledException::new);
                assertEquals(interrupt, Thread.currentThread().isInterrupted());
                return result;
            } finally {
                MDC.remove(CommonConstant.MDC_TRACE_ID);
            }
        });
        await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(5)).until(() -> batcher.inflight() == buyer);
        return future;
    }

    @Test
    void alreadyQueuedSecondBatchIsPlannedAtHandoffWithoutAnotherArrival() throws Exception {
        var pipeline = new CouponIssueBatcher(ledger, metrics, 2, 5, 10000);
        var reader = mock(CouponAdmissionReadAhead.class);
        var initial = mock(CouponAdmissionReadAhead.Pending.class);
        var following = mock(CouponAdmissionReadAhead.Pending.class);
        pipeline.configureReadAhead(reader);
        var next = List.of(new Request(4, "D", "trace4"), new Request(5, "E", "trace5"));
        when(reader.plan(44, pair)).thenReturn(initial);
        when(reader.plan(44, next)).thenReturn(following);
        when(ledger.accept(44, 1, "A")).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(10, TimeUnit.SECONDS));
            return accepted(1);
        });
        var last = new Acceptance(new CouponIssue(105, 44, 5, null, "E", 1, "{}", "trace5", 0, false), true);
        when(ledger.acceptBatch(44L, pair, initial)).thenAnswer(invocation -> {
            verify(following).submit();
            return List.of(new Outcome(accepted(2), null), new Outcome(accepted(3), null));
        });
        when(ledger.acceptBatch(44L, next, following)).thenReturn(List.of(new Outcome(accepted(4), null), new Outcome(last, null)));
        var futures = new ArrayList<Future<Acceptance>>();
        for (int id = 1; id <= 5; id++) {
            int buyer = id;
            futures.add(pool.submit(() -> {
                MDC.put(CommonConstant.MDC_TRACE_ID, "trace" + buyer);
                try {
                    return pipeline.accept(44, buyer, "ABCDE".substring(buyer - 1, buyer), CouponClaimThrottledException::new);
                } finally {
                    MDC.remove(CommonConstant.MDC_TRACE_ID);
                }
            }));
            if (buyer == 1) {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
            }
            await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(5)).until(() -> pipeline.inflight() == buyer);
        }
        verify(reader, never()).plan(44, next);
        resume.countDown();
        for (var future : futures) {
            assertTrue(future.get(5, TimeUnit.SECONDS).created());
        }
        verify(reader).plan(44, pair);
        verify(reader).plan(44, next);
        assertEquals(0, pipeline.inflight());
    }

    @Test
    void queuedBatchCanReadWhileThePreviousOwnerIsCommittingButCannotStartItsWrites() throws Exception {
        var observed = new CountDownLatch(1);
        when(ledger.preflightAvailable()).thenReturn(true);
        when(ledger.readUpcomingWallet(44L, pair)).thenAnswer(invocation -> {
            observed.countDown();
            return java.util.Optional.of(java.util.Map.of());
        });
        when(ledger.acceptBatch(eq(44L), eq(pair), any(CouponAdmissionReadAhead.Pending.class)))
                .thenReturn(List.of(new Outcome(accepted(2), null), new Outcome(accepted(3), null)));
        try (var reader = new CouponAdmissionReadAhead(ledger, registry)) {
            batcher.configureReadAhead(reader);
            var first = blockFirst();
            var second = submit(2, "B", false);
            verify(ledger, never()).readUpcomingWallet(44L, pair);
            var third = submit(3, "C", false);
            assertTrue(observed.await(5, TimeUnit.SECONDS));
            verify(ledger, never()).acceptBatch(eq(44L), eq(pair), any(CouponAdmissionReadAhead.Pending.class));
            resume.countDown();
            assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
            assertEquals(accepted(2), second.get(5, TimeUnit.SECONDS));
            assertEquals(accepted(3), third.get(5, TimeUnit.SECONDS));
            assertEquals(0, batcher.inflight());
        }
    }

    @Test
    void limitsInflightAcrossTemplatesAndHandsOffInOrderWithEachCallersTraceAndDecision() throws Exception {
        var soldOut = new BizException(ResultCode.COUPON_SOLD_OUT);
        when(ledger.acceptBatch(44, pair)).thenAnswer(invocation -> {
            assertFalse(Thread.currentThread().isInterrupted());
            return List.of(new Outcome(accepted(2), null), new Outcome(null, soldOut));
        });
        when(ledger.accept(44, 4, "D")).thenReturn(accepted(4));
        when(ledger.accept(55, 5, "E")).thenReturn(accepted(5));
        var first = blockFirst();
        var second = submit(2, "B", true);
        var third = submit(3, "C", false);
        var other = pool.submit(() -> batcher.accept(55, 5, "E", CouponClaimThrottledException::new));
        assertEquals(accepted(5), other.get(5, TimeUnit.SECONDS));
        var fourth = submit(4, "D", false);
        assertThrows(CouponClaimThrottledException.class, () -> batcher.accept(55, 6, "F", CouponClaimThrottledException::new));
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertEquals(accepted(2), second.get(5, TimeUnit.SECONDS));
        assertSame(soldOut, assertThrows(ExecutionException.class, () -> third.get(5, TimeUnit.SECONDS)).getCause());
        assertEquals(accepted(4), fourth.get(5, TimeUnit.SECONDS));
        assertEquals(0, batcher.inflight());
        verify(metrics, times(3)).admissionBatch(1);
        verify(metrics).admissionBatch(2);
        verify(metrics).record("admission_overflow", 1);
        verify(metrics, times(5)).duration(eq("admission_queue"), anyLong());
    }

    @Test
    void misplacedReceiptsAreNeverReturnedToAnotherCaller() throws Exception {
        when(ledger.acceptBatch(44, pair)).thenReturn(List.of(new Outcome(accepted(3), null), new Outcome(accepted(2), null)));
        var first = blockFirst();
        var second = submit(2, "B", false);
        var third = submit(3, "C", false);
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        for (var call : List.of(second, third)) {
            var failed = assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
            assertTrue(failed.getCause() instanceof DataIntegrityViolationException);
        }
        assertEquals(0, batcher.inflight());
    }

    @Test
    void expiredQueueMemberCannotBeAdmittedAfterTheCallerSawThrottling() throws Exception {
        var bounded = new CouponIssueBatcher(ledger, metrics, 2, 2, 50);
        bounded.configureLinger(20, registry);
        when(ledger.accept(44, 1, "A")).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(10, TimeUnit.SECONDS));
            return accepted(1);
        });
        var first = pool.submit(() -> bounded.accept(44, 1, "A", CouponClaimThrottledException::new));
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        assertThrows(CouponClaimThrottledException.class, () -> bounded.accept(44, 2, "B", CouponClaimThrottledException::new));
        assertEquals(1, bounded.inflight());
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        verify(ledger, never()).accept(44, 2, "B");
        verify(metrics).record("admission_timeout", 1);
        assertEquals(0, bounded.inflight());
    }

    @Test
    void failedBatchReleasesEveryCallerAndNextLeaderStillRuns() throws Exception {
        var failure = new IllegalStateException("rollback");
        when(ledger.acceptBatch(44, pair)).thenThrow(failure);
        when(ledger.accept(44, 4, "D")).thenReturn(accepted(4));
        var first = blockFirst();
        var second = submit(2, "B", false);
        var third = submit(3, "C", false);
        var fourth = submit(4, "D", false);
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        for (var failed : List.of(second, third)) {
            assertSame(failure, assertThrows(ExecutionException.class, () -> failed.get(5, TimeUnit.SECONDS)).getCause());
        }
        assertEquals(accepted(4), fourth.get(5, TimeUnit.SECONDS));
        assertEquals(0, batcher.inflight());
    }

    @Test
    void boundsTheWindowByQueueAgeAndPublishesTheConfiguredDuration() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> batcher.configureLinger(-1, registry));
        assertThrows(IllegalArgumentException.class, () -> batcher.configureLinger(51, registry));
        var shortQueue = new CouponIssueBatcher(ledger, metrics, 2, 3, 10);
        assertThrows(IllegalArgumentException.class, () -> shortQueue.configureLinger(10, registry));
        batcher.configureLinger(24, registry);
        assertEquals(2.0, registry.get("mall.coupon.issue.batch.limit").gauge().value());
        assertEquals(24.0, registry.get("mall.coupon.issue.batch.linger.ms").gauge().value());
        var filled = mock(CountDownLatch.class);
        assertFalse(batcher.awaitFill(filled, System.nanoTime() - TimeUnit.SECONDS.toNanos(1)));
        verify(filled, never()).await(anyLong(), any());
        when(filled.await(anyLong(), any())).thenReturn(true);
        assertTrue(batcher.awaitFill(filled, System.nanoTime()));
        verify(filled).await(anyLong(), eq(TimeUnit.NANOSECONDS));
    }

    @Test
    void everyWaitReportsExactlyOneWakeReason() {
        var observed = new CouponIssueMetrics(registry);
        for (var reason : List.of("linger_target", "linger_deadline", "linger_interrupted")) {
            observed.observeBatchWait(reason, System.nanoTime());
            assertEquals(1.0, registry.get("mall.coupon.issue.operations").tag("outcome", reason).counter().count());
        }
        assertEquals(3, registry.get("mall.coupon.issue.wait").tag("phase", "admission_linger").timer().count());
    }

    private Future<Acceptance> occupyLane(CouponIssueBatcher target) throws Exception {
        target.configureBucketCount(2);
        target.configureLinger(24, registry);
        when(ledger.acceptBucket(eq(44L), eq(1), any())).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(10, TimeUnit.SECONDS));
            return accepted(1);
        });
        var first = pool.submit(() -> target.accept(44, 1, "A", CouponClaimThrottledException::new));
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        return first;
    }

    @Test
    void otherActiveBucketsCannotTriggerLingerOnASparseLane() throws Exception {
        var first = occupyLane(batcher);
        when(ledger.acceptBucket(eq(44L), eq(0), any())).thenReturn(accepted(2));
        assertEquals(accepted(2), batcher.accept(44, 2, "B", CouponClaimThrottledException::new));
        verify(metrics, never()).observeBatchWait(any(), anyLong());
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertEquals(0, batcher.inflight());
    }

    @Test
    void admissionPeakSurvivesDrainAndNeverCountsAnOverflowTwice() throws Exception {
        batcher.configureLinger(0, registry);
        var active = registry.get("mall.coupon.issue.admission.active").gauge();
        var peak = registry.get("mall.coupon.issue.admission.peak").gauge();
        assertEquals(4.0, registry.get("mall.coupon.issue.admission.capacity").gauge().value());
        assertEquals(0.0, peak.value());
        var first = blockFirst();
        when(ledger.acceptBatch(44, pair)).thenReturn(List.of(new Outcome(accepted(2), null), new Outcome(accepted(3), null)));
        when(ledger.accept(44, 4, "D")).thenReturn(accepted(4));
        var second = submit(2, "B", false);
        var third = submit(3, "C", false);
        var fourth = submit(4, "D", false);
        assertThrows(CouponClaimThrottledException.class, () -> batcher.accept(55, 5, "E", CouponClaimThrottledException::new));
        assertEquals(4.0, active.value());
        assertEquals(4.0, peak.value());
        resume.countDown();
        for (var call : List.of(first, second, third, fourth)) {
            assertTrue(call.get(5, TimeUnit.SECONDS).created());
        }
        assertEquals(0.0, active.value());
        assertEquals(4.0, peak.value());
    }

    private CouponIssueBatcher controlledWindow() {
        return controlledWindow(new CouponIssueBatcher(ledger, metrics, 32, 16, 10000));
    }

    private CouponIssueBatcher controlledWindow(CouponIssueBatcher source) {
        var target = spy(source);
        doAnswer(call -> TimeUnit.MILLISECONDS.toNanos(24)).when(target).remainingBudget(anyLong());
        when(ledger.acceptBucketBatch(eq(44L), eq(1), any())).thenAnswer(call -> {
            assertFalse(Thread.currentThread().isInterrupted());
            List<Request> group = call.getArgument(2);
            assertTrue(group.stream().allMatch(r -> r.buyer() == 3 && r.key().equals("C")));
            var outcomes = new ArrayList<Outcome>();
            for (int index = 0; index < group.size(); index++) {
                outcomes.add(new Outcome(new Acceptance(accepted(3).issue(), index == 0), null));
            }
            return outcomes;
        });
        return target;
    }

    private Future<Acceptance> enqueueReplay(CouponIssueBatcher target) {
        return pool.submit(() -> target.accept(44, 3, "C", CouponClaimThrottledException::new));
    }

    private void awaitDepth(CouponIssueBatcher target, int expected) {
        await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(5)).until(() -> target.inflight() == expected);
    }

    @Test
    void stripedFirstRequestCanJoinItsReplayBeforeAdmission() throws Exception {
        var target = controlledWindow(batcher);
        target.configureBucketCount(2);
        target.configureLinger(12, registry);
        target.configureFirstRequest(true, registry);
        doAnswer(call -> {
            entered.countDown();
            return call.getArgument(0, CountDownLatch.class).await(5, TimeUnit.SECONDS);
        }).when(target).awaitFill(any(), anyLong());
        var first = enqueueReplay(target);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        var replay = enqueueReplay(target);
        assertEquals(accepted(3), first.get(5, TimeUnit.SECONDS));
        assertEquals(new Acceptance(accepted(3).issue(), false), replay.get(5, TimeUnit.SECONDS));
        verify(metrics).observeBatchWait(eq("linger_target"), anyLong());
        verify(ledger, never()).acceptBucket(eq(44L), eq(1), any());
        assertEquals(0, target.activeLaneCount());
        assertEquals(0, target.inflight());
    }

    @Test
    void firstRequestDeadlineAndLedgerFailureReleaseTheLane() throws Exception {
        var target = spy(batcher);
        target.configureBucketCount(2);
        target.configureLinger(12, registry);
        target.configureFirstRequest(true, registry);
        doAnswer(call -> TimeUnit.MILLISECONDS.toNanos(12)).when(target).remainingBudget(anyLong());
        doAnswer(call -> false).when(target).awaitFill(any(), anyLong());
        when(ledger.acceptBucket(eq(44L), eq(1), any()))
                .thenThrow(new IllegalStateException()).thenReturn(accepted(3));
        assertThrows(IllegalStateException.class, () -> target.accept(44, 3, "C", CouponClaimThrottledException::new));
        assertEquals(0, target.inflight());
        assertEquals(accepted(3), target.accept(44, 3, "C", CouponClaimThrottledException::new));
        verify(metrics, times(2)).observeBatchWait(eq("linger_deadline"), anyLong());
        assertEquals(0, target.activeLaneCount());
        assertEquals(1.0, registry.get("mall.coupon.issue.batch.collect.first").gauge().value());
    }

    @Test
    void wakesAtEightAndPreservesReceiptIdentityWhileAnotherTemplateProceeds() throws Exception {
        var target = controlledWindow();
        var collecting = new CountDownLatch(1);
        doAnswer(invocation -> {
            var filled = invocation.getArgument(0, CountDownLatch.class);
            collecting.countDown();
            return filled.await(5, TimeUnit.SECONDS);
        }).when(target).awaitFill(any(), anyLong());
        var first = occupyLane(target);
        var calls = new ArrayList<Future<Acceptance>>();
        calls.add(enqueueReplay(target));
        calls.add(enqueueReplay(target));
        awaitDepth(target, 3);
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertTrue(collecting.await(5, TimeUnit.SECONDS));
        when(ledger.acceptBucket(eq(55L), eq(1), any())).thenReturn(accepted(5));
        assertEquals(accepted(5), target.accept(55, 5, "E", CouponClaimThrottledException::new));
        for (int i = 2; i < 8; i++) {
            calls.add(enqueueReplay(target));
        }
        int created = 0;
        for (var call : calls) {
            var result = call.get(6, TimeUnit.SECONDS);
            assertEquals(103, result.issue().claimId());
            if (result.created()) {
                created++;
            }
        }
        assertEquals(1, created);
        verify(metrics).observeBatchWait(eq("linger_target"), anyLong());
        verify(metrics).admissionBatch(8);
        assertEquals(0, target.activeLaneCount());
        assertEquals(0, target.inflight());
    }

    @Test
    void customWakeIsCappedByBatchAndAdmissionCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new CouponIssueBatcher(ledger, metrics, 4, 16, 2000, 1));
        var target = new CouponIssueBatcher(ledger, metrics, 64, 16, 2000, 24);
        target.configureLinger(12, registry);
        assertEquals(16, registry.get("mall.coupon.issue.batch.wake.size").gauge().value());
        registry.clear();
        var narrow = new CouponIssueBatcher(ledger, metrics, 3, 16, 2000, 24);
        narrow.configureLinger(12, registry);
        assertEquals(3, registry.get("mall.coupon.issue.batch.wake.size").gauge().value());
    }

    @Test
    void configuredThresholdReleasesOneLaneWithoutChangingReplaySemantics() throws Exception {
        var target = controlledWindow(new CouponIssueBatcher(ledger, metrics, 32, 16, 10000, 4));
        var collecting = new CountDownLatch(1);
        doAnswer(call -> {
            collecting.countDown();
            return call.getArgument(0, CountDownLatch.class).await(5, TimeUnit.SECONDS);
        }).when(target).awaitFill(any(), anyLong());
        var first = occupyLane(target);
        var a = enqueueReplay(target);
        var b = enqueueReplay(target);
        awaitDepth(target, 3);
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertTrue(collecting.await(5, TimeUnit.SECONDS));
        var c = enqueueReplay(target);
        awaitDepth(target, 3);
        assertFalse(c.isDone());
        var d = enqueueReplay(target);
        int creations = 0;
        for (var f : List.of(a, b, c, d)) {
            var acceptance = f.get(6, TimeUnit.SECONDS);
            assertEquals(103, acceptance.issue().claimId());
            if (acceptance.created()) {
                creations++;
            }
        }
        assertEquals(1, creations);
        verify(metrics).observeBatchWait(eq("linger_target"), anyLong());
        verify(metrics).admissionBatch(4);
        assertEquals(0, target.inflight());
    }

    @Test
    void deadlineCompletesASmallBatchEvenWithoutFurtherRequests() throws Exception {
        var target = controlledWindow();
        var first = occupyLane(target);
        var second = enqueueReplay(target);
        var third = enqueueReplay(target);
        awaitDepth(target, 3);
        resume.countDown();
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertEquals(103, second.get(5, TimeUnit.SECONDS).issue().claimId());
        assertEquals(103, third.get(5, TimeUnit.SECONDS).issue().claimId());
        verify(metrics).observeBatchWait(eq("linger_deadline"), anyLong());
        assertEquals(0, target.inflight());
    }

    @Test
    void interruptedLeaderCompletesTheSameTicketAndRestoresItsInterrupt() throws Exception {
        var target = controlledWindow();
        doAnswer(invocation -> {
            throw new InterruptedException();
        }).when(target).awaitFill(any(), anyLong());
        var first = occupyLane(target);
        var leader = pool.submit(() -> {
            assertEquals(accepted(3), target.accept(44, 3, "C", CouponClaimThrottledException::new));
            return Thread.interrupted();
        });
        awaitDepth(target, 2);
        var follower = enqueueReplay(target);
        awaitDepth(target, 3);
        resume.countDown();
        assertTrue(leader.get(5, TimeUnit.SECONDS));
        assertFalse(follower.get(5, TimeUnit.SECONDS).created());
        verify(metrics).observeBatchWait(eq("linger_interrupted"), anyLong());
        assertEquals(accepted(1), first.get(5, TimeUnit.SECONDS));
        assertEquals(0, target.inflight());
    }

    private static CouponTemplate activeRedisTemplate(long id) {
        var template = new CouponTemplate();
        template.setId(id);
        template.setMerchantId(9L);
        template.setRedisIssueEpoch("epoch");
        template.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        template.setEndTime(LocalDateTime.now().plusDays(1));
        template.setValidDays(1);
        return template;
    }

    private static Outcome redisOutcome(long templateId, Request request) {
        long claimId = 1000L + request.buyer();
        var receipt = CouponClaimReceipt.of(claimId, true);
        var issue = new CouponIssue(claimId, templateId, request.buyer(), 9L, request.key(), 0,
                null, request.traceId(), 0, true);
        return new Outcome(new Acceptance(issue, false, null, receipt), null);
    }

    @Test
    void redisAdmissionLanesValidateBoundsAndReportBaselineAndEffectiveMetrics() {
        var mockWallet = mock(RedisCouponWallet.class);
        var baseline = new CouponIssueBatcher(ledger, metrics, 2, 4, 10000);
        ReflectionTestUtils.setField(baseline, "redisWallet", mockWallet);
        baseline.configureRedisAdmissionLanes(1, registry);
        assertEquals(1.0, registry.get("mall.coupon.redis.wallet.admission.lanes").gauge().value());
        assertEquals(0.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());

        assertThrows(IllegalArgumentException.class, () -> baseline.configureRedisAdmissionLanes(-1, registry));
        assertThrows(IllegalArgumentException.class, () -> baseline.configureRedisAdmissionLanes(0, registry));
        assertThrows(IllegalArgumentException.class, () -> baseline.configureRedisAdmissionLanes(3, registry));

        var trial = new CouponIssueBatcher(ledger, metrics, 2, 4, 10000);
        var trialMeters = new SimpleMeterRegistry();
        try {
            trial.configureRedisAdmissionLanes(2, trialMeters);
            assertEquals(1.0, trialMeters.get("mall.coupon.redis.wallet.admission.lanes").gauge().value());
            ReflectionTestUtils.setField(trial, "redisWallet", mockWallet);
            assertEquals(2.0, trialMeters.get("mall.coupon.redis.wallet.admission.lanes").gauge().value());
            assertEquals(0.0, trialMeters.get("mall.coupon.redis.wallet.admission.secondary").counter().count());
            trial.configureBucketCount(2);
            assertEquals(1.0, trialMeters.get("mall.coupon.redis.wallet.admission.lanes").gauge().value());
        } finally {
            trialMeters.close();
        }
    }

    @Test
    void coldAndWarmTicketsKeepBuyerAffinityInBothSubmissionModes() throws Exception {
        verifyRedisLanes(false);
        try (var asyncWorkers = new CouponAdmissionWorkers(2, 8, registry)) {
            batcher.configureWorkers(asyncWorkers);
            verifyRedisLanes(true);
        }
    }

    private void verifyRedisLanes(boolean asynchronous) throws Exception {
        var wallet = mock(RedisCouponWallet.class);
        var template = activeRedisTemplate(44L);
        var bothEntered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var oddAllocations = new AtomicInteger();
        when(wallet.isHotActive(44L)).thenReturn(false, true);
        when(wallet.forClaim(44L)).thenReturn(template);
        when(wallet.accept(eq(template), any())).thenAnswer(call -> {
            List<Request> batch = call.getArgument(1);
            long buyer = batch.get(0).buyer();
            if (buyer == 3L) {
                oddAllocations.incrementAndGet();
            }
            if (buyer != 1L) {
                bothEntered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            return batch.stream().map(req -> redisOutcome(44L, req)).toList();
        });
        ReflectionTestUtils.setField(batcher, "redisWallet", wallet);
        batcher.configureRedisAdmissionLanes(2, registry);
        var secondary = registry.get("mall.coupon.redis.wallet.admission.secondary").counter();
        double before = secondary.count();
        assertEquals(1001L, batcher.accept(44L, 1L, "cold", CouponClaimThrottledException::new).issue().claimId());
        assertEquals(before, secondary.count());
        var even = requestGrant(2, asynchronous);
        var odd = requestGrant(3, asynchronous);
        assertTrue(bothEntered.await(5, TimeUnit.SECONDS));
        var retry = requestGrant(3, asynchronous);
        awaitDepth(batcher, 3);
        assertEquals(2, batcher.activeLaneCount());
        assertEquals(1, oddAllocations.get());
        release.countDown();
        assertEquals(1002L, even.get(5, TimeUnit.SECONDS).issue().claimId());
        assertEquals(1003L, odd.get(5, TimeUnit.SECONDS).issue().claimId());
        assertEquals(odd.get().walletReceipt(), retry.get(5, TimeUnit.SECONDS).walletReceipt());
        assertEquals(2, oddAllocations.get());
        assertEquals(before + 2, secondary.count());
        assertEquals(0, batcher.inflight());
        assertEquals(0, batcher.activeLaneCount());
    }

    private Future<Acceptance> requestGrant(long buyer, boolean asynchronous) {
        if (asynchronous) {
            return batcher.submit(44L, buyer, "K", CouponClaimThrottledException::new).toCompletableFuture();
        }
        return pool.submit(() -> batcher.accept(44L, buyer, "K", CouponClaimThrottledException::new));
    }

    @Test
    void twoRedisLanesShareMaxInflightSkipOverflowCountAndRecoverAfterFailureAndFallback() throws Exception {
        var template = activeRedisTemplate(44L);
        var mockWallet = mock(RedisCouponWallet.class);
        var evenEntered = new CountDownLatch(1);
        var evenRelease = new CountDownLatch(1);
        var oddEntered = new CountDownLatch(1);
        var oddRelease = new CountDownLatch(1);
        var boom = new IllegalStateException("secondary lane failed");

        when(mockWallet.isHotActive(44L)).thenReturn(true, true, true, true, false);
        when(mockWallet.forClaim(44L)).thenReturn(template);
        when(mockWallet.accept(eq(template), any())).thenAnswer(call -> {
            List<Request> batch = call.getArgument(1);
            long buyer = batch.get(0).buyer();
            if (buyer == 2L) {
                evenEntered.countDown();
                assertTrue(evenRelease.await(5, TimeUnit.SECONDS));
            } else if (buyer == 1L) {
                oddEntered.countDown();
                assertTrue(oddRelease.await(5, TimeUnit.SECONDS));
                throw boom;
            }
            return batch.stream().map(req -> redisOutcome(44L, req)).toList();
        });

        var bounded = new CouponIssueBatcher(ledger, metrics, 2, 2, 10000);
        ReflectionTestUtils.setField(bounded, "redisWallet", mockWallet);
        bounded.configureRedisAdmissionLanes(2, registry);

        var evenCall = pool.submit(() -> bounded.accept(44L, 2L, "K2", CouponClaimThrottledException::new));
        assertTrue(evenEntered.await(5, TimeUnit.SECONDS));
        var oddCall = pool.submit(() -> bounded.accept(44L, 1L, "K1", CouponClaimThrottledException::new));
        assertTrue(oddEntered.await(5, TimeUnit.SECONDS));
        assertEquals(2, bounded.inflight());
        assertEquals(1.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());

        assertThrows(CouponClaimThrottledException.class,
                () -> bounded.accept(44L, 3L, "K3", CouponClaimThrottledException::new));
        assertEquals(1.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());
        verify(metrics).record("admission_overflow", 1);

        evenRelease.countDown();
        oddRelease.countDown();
        assertEquals(1002L, evenCall.get(5, TimeUnit.SECONDS).issue().claimId());
        assertSame(boom, assertThrows(ExecutionException.class, () -> oddCall.get(5, TimeUnit.SECONDS)).getCause());
        assertEquals(0, bounded.inflight());
        assertEquals(0, bounded.activeLaneCount());

        assertEquals(1005L, bounded.accept(44L, 5L, "K5", CouponClaimThrottledException::new).issue().claimId());
        assertEquals(2.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());

        assertEquals(1007L, bounded.accept(44L, 7L, "K7", CouponClaimThrottledException::new).issue().claimId());
        assertEquals(2.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());
        assertEquals(0, bounded.inflight());
        assertEquals(0, bounded.activeLaneCount());
    }

    @Test
    void defaultSingleRedisLaneKeepsOppositeParitiesOnOneLaneWithoutSecondaryCount() throws Exception {
        var template = activeRedisTemplate(44L);
        var mockWallet = mock(RedisCouponWallet.class);
        var enteredSingle = new CountDownLatch(1);
        var releaseSingle = new CountDownLatch(1);
        var calls = new AtomicInteger();

        when(mockWallet.forClaim(44L)).thenReturn(template);
        when(mockWallet.accept(eq(template), any())).thenAnswer(call -> {
            List<Request> batch = call.getArgument(1);
            if (calls.getAndIncrement() == 0) {
                enteredSingle.countDown();
                assertTrue(releaseSingle.await(5, TimeUnit.SECONDS));
            }
            return batch.stream().map(req -> redisOutcome(44L, req)).toList();
        });

        var baseline = new CouponIssueBatcher(ledger, metrics, 2, 4, 10000);
        ReflectionTestUtils.setField(baseline, "redisWallet", mockWallet);
        baseline.configureRedisAdmissionLanes(1, registry);
        assertEquals(1.0, registry.get("mall.coupon.redis.wallet.admission.lanes").gauge().value());

        var evenCall = pool.submit(() -> baseline.accept(44L, 2L, "K2", CouponClaimThrottledException::new));
        assertTrue(enteredSingle.await(5, TimeUnit.SECONDS));
        var oddCall = pool.submit(() -> baseline.accept(44L, 1L, "K1", CouponClaimThrottledException::new));
        awaitDepth(baseline, 2);
        assertEquals(1, baseline.activeLaneCount());
        assertEquals(1, calls.get());
        assertEquals(0.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());

        releaseSingle.countDown();
        assertEquals(1002L, evenCall.get(5, TimeUnit.SECONDS).issue().claimId());
        assertEquals(1001L, oddCall.get(5, TimeUnit.SECONDS).issue().claimId());
        verify(mockWallet, never()).isHotActive(anyLong());
        assertEquals(0.0, registry.get("mall.coupon.redis.wallet.admission.secondary").counter().count());
        assertEquals(0, baseline.inflight());
        assertEquals(0, baseline.activeLaneCount());
    }
}
