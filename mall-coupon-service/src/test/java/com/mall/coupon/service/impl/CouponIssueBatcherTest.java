package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.dao.DataIntegrityViolationException;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueBatcherTest {
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueMetrics metrics = mock();
    private final CouponIssueBatcher batcher = new CouponIssueBatcher(ledger, metrics, 2, 4, 10000);
    private final ExecutorService pool = Executors.newFixedThreadPool(4);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final List<Request> pair = List.of(new Request(2, "B", "trace2"), new Request(3, "C", "trace3"));

    @AfterEach
    void close() throws InterruptedException {
        resume.countDown();
        pool.shutdownNow();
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
}
