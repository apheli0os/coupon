package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.job.CouponIssueRecoveryJob;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.service.CouponClaimReservations;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.UncategorizedSQLException;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueDeliveryTest {
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueWallet wallets = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final CouponIssueHolds holds = mock();
    private final CouponClaimReservations claims = mock();
    private final UserCouponCacheService cache = mock();
    private final CouponIssueMapper issues = mock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueMetrics metrics = new CouponIssueMetrics(registry);
    private final CouponIssueShardExecutor executor = new CouponIssueShardExecutor(2);
    private final CouponIssueDelivery service = new CouponIssueDelivery(ledger, wallets, snapshots, holds, claims,
            cache, mock(), issues, metrics, executor);
    private final CouponIssueDelivery prefetched = new CouponIssueDelivery(ledger, wallets, snapshots, holds, claims,
            cache, mock(), issues, metrics, executor, true);

    @org.junit.jupiter.api.BeforeEach
    void singleDatabase() {
        routeBy(user -> 0);
    }

    private void routeBy(LongFunction<?> route) {
        org.mockito.Mockito.doReturn(route).when(wallets).routes();
    }

    @org.junit.jupiter.api.AfterEach
    void close() {
        executor.close();
        registry.close();
    }

    @Test
    void waitingBuyerIsNotNotifiedByFailedOrUnverifiedConfirmations() throws Exception {
        var signals = new CouponDeliverySignals(registry, 2, 5000);
        service.bindDeliverySignals(signals);
        var pending = row(99, 1);
        var result = signals.await(99, pending.userId(), pending.receipt()).toCompletableFuture();
        when(snapshots.decode(pending)).thenReturn(message(1));
        when(ledger.confirm(99, List.of(1L))).thenThrow(new DataAccessResourceFailureException("commit"))
                .thenReturn(0, 1);
        assertThrows(DataAccessResourceFailureException.class, () -> service.expediteLeased(pending));
        assertEquals(false, result.isDone());
        service.expediteLeased(pending);
        assertEquals(false, result.isDone());
        service.expediteLeased(pending);
        assertEquals("DELIVERED", result.get(1, TimeUnit.SECONDS).state().name());
    }

    @Test
    void expediteCountsFirstConfirmationSeparatelyFromConcurrentRedelivery() {
        var pending = row(99, 1);
        when(snapshots.decode(pending)).thenReturn(message(1));
        when(ledger.confirm(99, List.of(1L))).thenReturn(0, 1);
        var credited = registry.get(CouponIssueExpediteService.OPERATIONS_METRIC).tag("outcome", "credited").counter();
        var replayed = registry.get(CouponIssueExpediteService.OPERATIONS_METRIC).tag("outcome", "replayed").counter();
        assertEquals(true, service.expediteLeased(pending));
        assertEquals(0, credited.count());
        assertEquals(1, replayed.count());
        assertEquals(true, service.expediteLeased(pending));
        assertEquals(1, credited.count());
        assertEquals(1, replayed.count());
    }

    @Test
    void clockDeferralLeavesWalletAndReservationForSqlRecoveryWithoutDiscardingTheKafkaBatch() {
        var message = message(1);
        var pending = row(99, 1);
        when(ledger.registered(99, List.of(message))).thenReturn(List.of(pending));
        when(snapshots.decode(pending)).thenReturn(message);
        when(ledger.confirm(99, List.of(1L))).thenThrow(new CouponIssueLedger.ConfirmationClockDeferred()).thenReturn(1);
        when(issues.expediteClockRetry(99, List.of(1L))).thenReturn(1);
        service.consume(List.of(message), true);
        verify(issues).expediteClockRetry(99, List.of(1L));
        verify(holds, never()).finish(pending);
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "confirmation_clock_rescheduled").counter().count());
        service.recover(List.of(pending));
        verify(holds).finish(pending);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void recoveryDefersOnlyTheLeasedTicketAndDoesNotHideReschedulingFailures() {
        var pending = row(99, 1);
        var healthy = row(100, 2);
        when(snapshots.decode(any())).thenReturn(message(1), message(2), message(1));
        when(ledger.lease(128)).thenReturn(List.of(pending, healthy));
        when(ledger.confirm(99, List.of(1L))).thenThrow(new CouponIssueLedger.ConfirmationClockDeferred());
        when(ledger.confirm(100, List.of(2L))).thenReturn(1);
        var outage = new DataAccessResourceFailureException("clock rescheduling unavailable");
        when(issues.rescheduleLeasedClockRetry(99, List.of(pending))).thenReturn(1).thenThrow(outage);
        new CouponIssueRecoveryJob(ledger, service, issues, metrics).retry();
        verify(issues).rescheduleLeasedClockRetry(99, List.of(pending));
        verify(holds, never()).finish(pending);
        verify(holds).finish(healthy);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "recovery_clock_rescheduled").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "recovery_error").counter().count());
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> service.recoverLeased(List.of(pending))));
    }

    @Test
    void legacyPreReadOutageDoesNotRetryIndividualRowsOrSkipHealthyRoutes() {
        routeBy(user -> user % 2);
        var first = message(1);
        var second = message(3);
        var healthy = message(2);
        var outage = new DataAccessResourceFailureException("wallet pre-read");
        when(ledger.registerLegacy(99, List.of(first, second))).thenThrow(outage);
        var pending = row(99, 2);
        when(ledger.registerLegacy(99, List.of(healthy))).thenReturn(List.of(pending));
        when(snapshots.decode(pending)).thenReturn(healthy);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> service.consume(List.of(first, healthy, second), false)));
        verify(ledger, org.mockito.Mockito.times(2)).registerLegacy(eq(99L), anyList());
        verify(wallets).materialize(List.of(healthy));
        verify(ledger).confirm(99, List.of(2L));
        verify(holds).finish(pending);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "shard_failed").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    private CouponClaimMessage message(long id) {
        var message = new CouponClaimMessage();
        message.setTemplateId(99L);
        message.setUserId(id + 17);
        message.setId(id);
        return message;
    }

    @Test
    void outageWhileIsolatingOneBadRowStopsTheAffectedShardAndLetsOthersFinish() {
        routeBy(user -> user % 2);
        var bad = message(1);
        var lost = message(3);
        var later = message(5);
        var healthy = message(2);
        var outage = new DataAccessResourceFailureException("disconnected during isolation");
        when(ledger.registered(99, List.of(bad, lost, later))).thenThrow(new DataIntegrityViolationException("bad group"));
        when(ledger.registered(99, List.of(bad))).thenThrow(new DataIntegrityViolationException("bad row"));
        when(ledger.registered(99, List.of(lost))).thenThrow(outage);
        var pending = row(99, 2);
        when(ledger.registered(99, List.of(healthy))).thenReturn(List.of(pending));
        when(snapshots.decode(pending)).thenReturn(healthy);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> service.consume(List.of(bad, lost, later, healthy), true)));
        verify(ledger, never()).registered(99, List.of(later));
        verify(ledger).confirm(99, List.of(2L));
        verify(holds).finish(pending);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "shard_failed").counter().count());
    }

    @Test
    void confirmationOutageKeepsOnlyFailedShardPendingAndReplaySkipsDeliveredWallet() {
        routeBy(user -> user % 2);
        var first = message(1);
        var second = message(3);
        var healthy = message(2);
        var pending = row(99, 2);
        var delivered = new CouponIssue(2, 99, pending.userId(), null, pending.requestKey(), 1, "{}", "trace", 1, true);
        when(ledger.registered(99, List.of(first, second))).thenReturn(List.of(row(99, 1), row(99, 3)));
        when(ledger.registered(99, List.of(healthy))).thenReturn(List.of(pending)).thenReturn(List.of(delivered));
        when(snapshots.decode(row(99, 1))).thenReturn(first);
        when(snapshots.decode(row(99, 3))).thenReturn(second);
        when(snapshots.decode(pending)).thenReturn(healthy);
        var outage = new DataAccessResourceFailureException("confirmation lock");
        when(ledger.confirm(99, List.of(1L, 3L))).thenThrow(outage).thenReturn(2);
        when(ledger.confirm(99, List.of(2L))).thenReturn(1);
        var batch = List.of(first, healthy, second);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> service.consume(batch, true)));
        verify(holds).finish(pending);
        verify(holds, never()).finish(row(99, 1));
        verify(holds, never()).finish(row(99, 3));
        verify(ledger).confirm(99, List.of(1L, 3L));
        verify(ledger, times(2)).registered(eq(99L), anyList());
        service.consume(batch, true);
        verify(wallets).materialize(List.of(healthy));
        verify(cache).evictIssuedWallet(pending.userId());
        verify(ledger).confirm(99, List.of(2L));
        verify(holds).finish(delivered);
        verify(holds).finishBatch(99, List.of(row(99, 1), row(99, 3)));
        verify(cache, org.mockito.Mockito.times(2)).evictIssuedWallets(List.of(18L, 20L));
        var sizes = registry.get("mall.coupon.issue.batch.size").tag("phase", "delivery").summary();
        assertEquals(3, sizes.count());
        assertEquals(5, sizes.totalAmount());
        assertEquals(3, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    private CouponIssue row(long template, long id) {
        return new CouponIssue(id, template, id + 17, null, "k" + id, 1, "{}", "trace", 1, false);
    }

    @Test
    void aPersistentFailureCannotStarveAnotherShardAndTheNextTemplateInRecovery() {
        var bad = row(11, 101);
        var good = row(11, 102);
        var later = row(12, 103);
        when(snapshots.decode(any())).thenAnswer(call -> {
            var message = new CouponClaimMessage();
            message.setId(call.<CouponIssue>getArgument(0).claimId());
            return message;
        });
        doAnswer(call -> {
            if (call.<List<CouponClaimMessage>>getArgument(0).stream().anyMatch(m -> m.getId() == 101)) {
                throw new UncategorizedSQLException("wallet insert", "operation", new SQLException("one row", "45000", 1644));
            }
            return null;
        }).when(wallets).materialize(anyList());
        when(ledger.lease(128)).thenReturn(List.of(bad, good, later));
        when(ledger.confirm(11, List.of(102L))).thenReturn(1);
        when(ledger.confirm(12, List.of(103L))).thenReturn(1);
        new CouponIssueRecoveryJob(ledger, service, issues, metrics).retry();
        verify(issues).recordFailure(101L, "DATA_CONFLICT");
        verify(holds, never()).finish(bad);
        verify(holds).finish(good);
        verify(holds).finish(later);
        verify(cache, never()).evictIssuedWallet(bad.userId());
        assertEquals(2, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    @Test
    void missingTemplateIsolatedWithoutTreatingAnOutageAsDataLoss() {
        var orphan = row(7, 10);
        var valid = row(8, 11);
        when(snapshots.decode(any())).thenReturn(new CouponClaimMessage());
        when(ledger.confirm(7, List.of(10L))).thenThrow(new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND));
        when(ledger.confirm(8, List.of(11L))).thenReturn(1);
        service.recover(List.of(orphan, valid));
        verify(issues).recordFailure(10, "DATA_CONFLICT");
        verify(holds, never()).finish(orphan);
        verify(holds).finish(valid);
        var outage = new BizException(ResultCode.SYSTEM_ERROR);
        assertSame(outage, assertThrows(BizException.class, () -> CouponIssueDelivery.isolate(outage)));
    }

    @Test
    void connectionAndLockFailuresKeepTheWholeBatchEligible() {
        var outage = new DataAccessResourceFailureException("database unavailable");
        when(snapshots.decode(any())).thenThrow(outage);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> service.recover(List.of(row(4, 33), row(4, 34)))));
        verify(issues, never()).recordFailure(org.mockito.ArgumentMatchers.anyLong(), any());
        for (int code : List.of(1213, 1205, 1040, 1366, 3819)) {
            var failure = new UncategorizedSQLException("query", "sql", new SQLException("fault", "HY000", code));
            if (code == 1366 || code == 3819) {
                assertSame(failure, CouponIssueDelivery.isolate(failure).getCause());
            } else {
                assertSame(failure, assertThrows(UncategorizedSQLException.class, () -> CouponIssueDelivery.isolate(failure)));
            }
        }
    }

    @Test
    void completionUsesOriginalProofAndNeverGrantsAnInvalidRecord() {
        var message = message(88);
        var pending = row(99, 88);
        when(ledger.registered(eq(99L), anyList())).thenReturn(List.of(pending));
        when(snapshots.decode(pending)).thenReturn(message);
        doThrow(new IllegalStateException("Redis disconnected")).when(holds).finish(pending);
        assertThrows(DataIntegrityViolationException.class, () -> service.consume(java.util.Arrays.asList(null, message), true));
        var sequence = org.mockito.Mockito.inOrder(wallets, cache, ledger, holds);
        sequence.verify(wallets).materialize(List.of(message));
        sequence.verify(cache).evictIssuedWallet(pending.userId());
        sequence.verify(ledger).confirm(99, List.of(88L));
        sequence.verify(holds).finish(pending);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "cleanup_failed").counter().count());
    }

    @Test
    void metricsOnlyReportSuccessfulBacklogSamples() {
        var job = new CouponIssueRecoveryJob(ledger, service, issues, metrics);
        when(issues.outstanding()).thenReturn(2L).thenThrow(new IllegalStateException());
        when(issues.sampleBacklog()).thenReturn(
                new CouponIssueMapper.BacklogSample(10_000L, 10_000L, 88L, 9_902L, 98L, 98L));
        job.observe();
        var last = registry.get("mall.coupon.issue.sample.timestamp.seconds").gauge().value();
        job.observe();
        assertEquals(2, registry.get("mall.coupon.issue.pending").gauge().value());
        assertEquals(98, registry.get("mall.coupon.issue.oldest.pending.ms").gauge().value());
        assertEquals(98, registry.get("mall.coupon.issue.oldest.pending.raw.ms").gauge().value());
        assertEquals(last, registry.get("mall.coupon.issue.sample.timestamp.seconds").gauge().value());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "sampling_error").counter().count());
    }

    @Test
    void observationRecordsClockBackwardAnomalyWhilePreservingRawEvidence() {
        var clock = new java.util.concurrent.atomic.AtomicLong(1_000_000_000L);
        var job = new CouponIssueRecoveryJob(ledger, service, issues, metrics, 1_000L, clock::get);
        when(issues.outstanding()).thenReturn(1L, 1L);
        when(issues.sampleBacklog()).thenReturn(
                new CouponIssueMapper.BacklogSample(10_000L, 10_000L, 88L, 9_900L, 100L, 100L),
                new CouponIssueMapper.BacklogSample(10_100L, 10_100L, 89L, 10_350L, -250L, -250L));
        job.observe();
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(-250.0, registry.get("mall.coupon.issue.oldest.pending.raw.ms").gauge().value());
        assertEquals(150.0, registry.get("mall.coupon.issue.oldest.pending.ms").gauge().value());
        assertEquals(1.0, registry.get("mall.coupon.issue.clock.anomalies").tag("kind", "backward").counter().count());
    }

    @Test
    void observationDetectsCrossTransactionSkewAndPreservesBackwardEvidenceAcrossFailure() {
        var clock = new java.util.concurrent.atomic.AtomicLong(1_000_000_000L);
        var job = new CouponIssueRecoveryJob(ledger, service, issues, metrics, 1_000L, clock::get);
        when(issues.outstanding()).thenReturn(1L, 1L, 1L, 1L, 0L);
        when(issues.sampleBacklog())
                .thenReturn(
                        new CouponIssueMapper.BacklogSample(10_000L, 10_005L, 88L, 9_400L, 600L, 605L),
                        new CouponIssueMapper.BacklogSample(10_495L, 10_505L, 89L, 10_500L, -5L, 5L),
                        new CouponIssueMapper.BacklogSample(9_800L, 9_805L, 90L, 9_650L, 150L, 155L))
                .thenThrow(new IllegalStateException("db down"))
                .thenReturn(
                        new CouponIssueMapper.BacklogSample(10_000L, 10_005L, 88L, 9_400L, 600L, 605L),
                        new CouponIssueMapper.BacklogSample(10_500L, 10_505L, null, null, null, null));
        job.observe();
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(1.0, registry.get("mall.coupon.issue.clock.anomalies").tag("kind", "cross_tx").counter().count());
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(1.0, registry.get("mall.coupon.issue.clock.anomalies").tag("kind", "backward").counter().count());
        assertEquals(505.0, registry.get("mall.coupon.issue.oldest.pending.ms").gauge().value());
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(1.0, registry.get("mall.coupon.issue.operations").tag("outcome", "sampling_error").counter().count());
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(-1.0, registry.get("mall.coupon.issue.oldest.pending.ms").gauge().value());
        assertEquals(1.0, registry.get("mall.coupon.issue.clock.anomalies").tag("kind", "uncalibrated").counter().count());
        clock.addAndGet(500_000_000L);
        job.observe();
        assertEquals(0.0, registry.get("mall.coupon.issue.oldest.pending.ms").gauge().value());
    }

    @Test
    void eightShardsUseOnePrefetchReadAndDeliverIndependently() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var rows = batch.stream().map(m -> row(99, m.getId())).toList();
        var byId = indexMessages(batch);
        when(ledger.registered(99, batch)).thenReturn(rows);
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        prefetched.consume(batch, true);
        verify(ledger, times(1)).registered(eq(99L), anyList());
        verify(ledger).registered(99, batch);
        verify(wallets, times(8)).materialize(anyList());
        verify(cache, times(8)).evictIssuedWallet(org.mockito.ArgumentMatchers.anyLong());
        verify(ledger, times(8)).confirm(eq(99L), anyList());
        verify(holds, times(8)).finish(any());
        assertEquals(8, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void largeMultiShardBatchChunksPrefetchWithinLimit() {
        routeBy(user -> user % 8);
        var batch = messages(1, 300);
        var byId = indexMessages(batch);
        var chunkSizes = Collections.synchronizedList(new ArrayList<Integer>());
        when(ledger.registered(eq(99L), anyList())).thenAnswer(call -> {
            List<CouponClaimMessage> chunk = call.getArgument(1);
            chunkSizes.add(chunk.size());
            return chunk.stream().map(m -> row(99, m.getId())).toList();
        });
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        prefetched.consume(batch, true);
        assertEquals(List.of(CouponIssueDelivery.PREFETCH_BATCH_LIMIT, 44), chunkSizes);
        assertEquals(300, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void prefetchConflictFallsBackPerShardWithoutBlockingHealthyShards() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var bad = batch.get(2);
        var byId = indexMessages(batch);
        when(ledger.registered(99, batch)).thenThrow(new DataIntegrityViolationException("bad row in batch"));
        for (var message : batch) {
            if (message == bad) {
                when(ledger.registered(99, List.of(bad))).thenThrow(new DataIntegrityViolationException("bad row"));
            } else {
                when(ledger.registered(99, List.of(message))).thenReturn(List.of(row(99, message.getId())));
            }
        }
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        assertThrows(DataIntegrityViolationException.class, () -> prefetched.consume(batch, true));
        verify(ledger, times(9)).registered(eq(99L), anyList());
        verify(holds, never()).finish(row(99, bad.getId()));
        assertEquals(7, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    @Test
    void conflictInsidePrefetchedMultiRowShardReReadsPerRowAndDeliversHealthySibling() {
        routeBy(user -> user % 2);
        var bad = message(1);
        var goodSibling = message(3);
        var healthyOther = message(2);
        var batch = List.of(bad, goodSibling, healthyOther);
        var byId = indexMessages(batch);
        var prefetchedOrder = List.of(bad, goodSibling, healthyOther);
        when(ledger.registered(99, prefetchedOrder))
                .thenReturn(List.of(row(99, 1), row(99, 3), row(99, 2)));
        when(ledger.registered(99, List.of(bad))).thenThrow(new DataIntegrityViolationException("re-read bad"));
        when(ledger.registered(99, List.of(goodSibling))).thenReturn(List.of(row(99, 3)));
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        doAnswer(call -> {
            List<CouponClaimMessage> group = call.getArgument(0);
            if (group.size() > 1 && group.stream().anyMatch(m -> m.getId() == 1L)) {
                throw new DataIntegrityViolationException("shard row rejected");
            }
            return null;
        }).when(wallets).materialize(anyList());
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        assertThrows(DataIntegrityViolationException.class, () -> prefetched.consume(batch, true));
        verify(ledger).registered(99, prefetchedOrder);
        verify(ledger).registered(99, List.of(bad));
        verify(ledger).registered(99, List.of(goodSibling));
        verify(ledger, never()).registered(99, List.of(healthyOther));
        verify(holds).finish(row(99, 2));
        verify(holds).finish(row(99, 3));
        verify(holds, never()).finish(row(99, 1));
        assertEquals(2, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    @Test
    void chunkTwoConflictPreservesChunkOnePrefetchAndFallsBackForUnprefetchedShards() {
        routeBy(user -> user % 8);
        var batch = new ArrayList<CouponClaimMessage>();
        long nextId = 0;
        for (int shard = 0; shard < 7; shard++) {
            int count = shard == 0 ? 40 : 36;
            for (int i = 0; i < count; i++) {
                long id = shard + 8L * nextId++;
                batch.add(messageForUser(id, shard + 8L * (i + 1)));
            }
        }
        var shardSeven = new ArrayList<CouponClaimMessage>();
        for (int i = 0; i < 8; i++) {
            long id = 10_000L + i;
            var message = messageForUser(id, 7L + 8L * (i + 1));
            shardSeven.add(message);
            batch.add(message);
        }
        var chunkOne = batch.subList(0, CouponIssueDelivery.PREFETCH_BATCH_LIMIT);
        var byId = indexMessages(batch);
        var bad = shardSeven.get(0);
        when(ledger.registered(99, chunkOne)).thenReturn(chunkOne.stream().map(m -> rowFor(m)).toList());
        when(ledger.registered(99, shardSeven)).thenThrow(new DataIntegrityViolationException("chunk two conflict"));
        for (var message : shardSeven) {
            if (message == bad) {
                when(ledger.registered(99, List.of(bad))).thenThrow(new DataIntegrityViolationException("bad item"));
            } else {
                when(ledger.registered(99, List.of(message))).thenReturn(List.of(rowFor(message)));
            }
        }
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        assertThrows(DataIntegrityViolationException.class, () -> prefetched.consume(batch, true));
        verify(ledger, times(1)).registered(99, chunkOne);
        verify(ledger, times(2)).registered(99, shardSeven);
        verify(ledger, times(11)).registered(eq(99L), anyList());
        verify(holds, never()).finish(rowFor(bad));
        assertEquals(263, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    @Test
    void prefetchOutageFailsFastWithoutReadStormAndAllowsRetry() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var rows = batch.stream().map(m -> row(99, m.getId())).toList();
        var byId = indexMessages(batch);
        var outage = new DataAccessResourceFailureException("ledger unavailable");
        when(ledger.registered(99, batch)).thenThrow(outage).thenReturn(rows);
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenAnswer(call -> call.<List<Long>>getArgument(1).size());
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> prefetched.consume(batch, true)));
        verify(ledger, times(1)).registered(eq(99L), anyList());
        verify(wallets, never()).materialize(anyList());
        verify(ledger, never()).confirm(eq(99L), anyList());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "shard_failed").counter().count());
        prefetched.consume(batch, true);
        verify(ledger, times(2)).registered(eq(99L), anyList());
        assertEquals(8, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void chunkTwoOutageFailsFastWithoutMaterializingChunkOne() {
        routeBy(user -> user % 8);
        var batch = new ArrayList<CouponClaimMessage>();
        long nextId = 1;
        for (int shard = 0; shard < 8; shard++) {
            for (int i = 0; i < 35; i++) {
                batch.add(messageForUser(nextId++, shard + 8L * (i + 1)));
            }
        }
        var chunkOne = batch.subList(0, CouponIssueDelivery.PREFETCH_BATCH_LIMIT);
        var chunkTwo = batch.subList(CouponIssueDelivery.PREFETCH_BATCH_LIMIT, batch.size());
        var outage = new DataAccessResourceFailureException("chunk two outage");
        when(ledger.registered(99, chunkOne)).thenReturn(chunkOne.stream().map(this::rowFor).toList());
        when(ledger.registered(99, chunkTwo)).thenThrow(outage);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> prefetched.consume(batch, true)));
        verify(ledger, times(1)).registered(99, chunkOne);
        verify(ledger, times(1)).registered(99, chunkTwo);
        verify(ledger, times(2)).registered(eq(99L), anyList());
        verify(wallets, never()).materialize(anyList());
        verify(ledger, never()).confirm(eq(99L), anyList());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "shard_failed").counter().count());
    }

    @Test
    void duplicateClaimIdsSkipPrefetchAndIsolateConflictsAndForgedOwners() {
        routeBy(user -> user % 2);
        var first = message(1);
        var sameUserDuplicate = message(1);
        sameUserDuplicate.setMerchantId(555L);
        var otherShard = message(2);
        var forged = messageForUser(1, 999L);
        var batch = List.of(first, sameUserDuplicate, otherShard, forged);
        when(ledger.registered(99, List.of(first, sameUserDuplicate)))
                .thenThrow(new DataIntegrityViolationException("tampered duplicate"));
        when(ledger.registered(99, List.of(first))).thenReturn(List.of(row(99, 1)));
        when(ledger.registered(99, List.of(sameUserDuplicate)))
                .thenThrow(new DataIntegrityViolationException("tampered duplicate"));
        when(ledger.registered(99, List.of(otherShard))).thenReturn(List.of(row(99, 2)));
        when(ledger.registered(99, List.of(forged))).thenThrow(new DataIntegrityViolationException("forged owner"));
        when(snapshots.decode(row(99, 1))).thenReturn(first);
        when(snapshots.decode(row(99, 2))).thenReturn(otherShard);
        when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
        assertThrows(DataIntegrityViolationException.class, () -> prefetched.consume(batch, true));
        verify(ledger, never()).registered(eq(99L), eq(List.of(first, sameUserDuplicate, otherShard)));
        verify(ledger).registered(99, List.of(otherShard));
        verify(ledger).registered(99, List.of(forged));
        verify(holds).finish(row(99, 1));
        verify(holds).finish(row(99, 2));
        assertEquals(2, registry.get("mall.coupon.issue.operations").tag("outcome", "conflict").counter().count());
    }

    @Test
    void identicalDuplicateClaimIdSkipsPrefetchAndDeliversOnce() {
        routeBy(user -> user % 2);
        var first = message(1);
        var duplicate = message(1);
        var otherShard = message(2);
        var batch = List.of(first, duplicate, otherShard);
        when(ledger.registered(99, List.of(first, duplicate))).thenReturn(List.of(row(99, 1)));
        when(ledger.registered(99, List.of(otherShard))).thenReturn(List.of(row(99, 2)));
        when(snapshots.decode(row(99, 1))).thenReturn(first);
        when(snapshots.decode(row(99, 2))).thenReturn(otherShard);
        when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
        prefetched.consume(batch, true);
        verify(ledger, never()).registered(eq(99L), eq(batch));
        verify(ledger, times(2)).registered(eq(99L), anyList());
        verify(holds).finish(row(99, 1));
        verify(holds).finish(row(99, 2));
        assertEquals(2, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void invalidOrIncompletePrefetchSnapshotsAreRejectedAndFallBackPerShard() {
        var m1 = message(1);
        var m2 = message(2);
        var valid1 = rowWithKey(99, 1, m1.getUserId(), "k1", false);
        var valid2 = rowWithKey(99, 2, m2.getUserId(), "k2", false);
        List<List<CouponIssue>> badSnapshots = Arrays.asList(
                null,
                List.of(valid1),
                List.of(rowWithKey(100, 1, m1.getUserId(), "k1", false), valid2),
                List.of(rowWithKey(99, 1, 999L, "k1", false), valid2),
                List.of(rowWithKey(99, 1, m1.getUserId(), null, false), valid2),
                List.of(valid1, valid1),
                List.of(valid1, rowWithKey(99, 999, m2.getUserId(), "k999", false)),
                Arrays.asList(valid1, null));
        for (var bad : badSnapshots) {
            var localLedger = mock(CouponIssueLedger.class);
            var localWallets = mock(CouponIssueWallet.class);
            var localSnapshots = mock(CouponIssueSnapshot.class);
            var localHolds = mock(CouponIssueHolds.class);
            var localRegistry = new SimpleMeterRegistry();
            var localMetrics = new CouponIssueMetrics(localRegistry);
            var localExecutor = new CouponIssueShardExecutor(2);
            try {
                var delivery = new CouponIssueDelivery(localLedger, localWallets, localSnapshots, localHolds,
                        claims, cache, mock(), issues, localMetrics, localExecutor, true);
                LongFunction<?> route = user -> user % 2;
                org.mockito.Mockito.doReturn(route).when(localWallets).routes();
                when(localLedger.registered(99, List.of(m1, m2))).thenReturn(bad);
                when(localLedger.registered(99, List.of(m1))).thenReturn(List.of(valid1));
                when(localLedger.registered(99, List.of(m2))).thenReturn(List.of(valid2));
                when(localSnapshots.decode(valid1)).thenReturn(m1);
                when(localSnapshots.decode(valid2)).thenReturn(m2);
                when(localLedger.confirm(eq(99L), anyList())).thenReturn(1);
                delivery.consume(List.of(m1, m2), true);
                verify(localLedger).registered(99, List.of(m1, m2));
                verify(localLedger).registered(99, List.of(m1));
                verify(localLedger).registered(99, List.of(m2));
                verify(localHolds).finish(valid1);
                verify(localHolds).finish(valid2);
                assertEquals(2, localRegistry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
            } finally {
                localExecutor.close();
                localRegistry.close();
            }
        }
    }

    @Test
    void staleUndeliveredPrefetchDoesNotDoubleCreditWhenAlreadyConfirmed() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var rows = batch.stream().map(m -> row(99, m.getId())).toList();
        var byId = indexMessages(batch);
        when(ledger.registered(99, batch)).thenReturn(rows);
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenReturn(0);
        prefetched.consume(batch, true);
        verify(ledger, times(1)).registered(eq(99L), anyList());
        verify(holds, times(8)).finish(any());
        assertEquals(0, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(8, registry.get("mall.coupon.issue.operations").tag("outcome", "replayed").counter().count());
    }

    @Test
    void singleShardLightPathSkipsExtraPrefetchRead() {
        routeBy(user -> 0);
        var batch = messages(1, 4);
        var rows = batch.stream().map(m -> row(99, m.getId())).toList();
        var byId = indexMessages(batch);
        when(ledger.registered(99, batch)).thenReturn(rows);
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(99, List.of(1L, 2L, 3L, 4L))).thenReturn(4);
        prefetched.consume(batch, true);
        verify(ledger, times(1)).registered(eq(99L), anyList());
        verify(ledger).registered(99, batch);
        assertEquals(4, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void eightShardsKeepBoundedConcurrencyWithSinglePrefetchRead() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var rows = batch.stream().map(m -> row(99, m.getId())).toList();
        var byId = indexMessages(batch);
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        var bothStarted = new CountDownLatch(2);
        when(ledger.registered(99, batch)).thenReturn(rows);
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        doAnswer(call -> {
            int current = active.incrementAndGet();
            peak.accumulateAndGet(current, Math::max);
            bothStarted.countDown();
            try {
                bothStarted.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } finally {
                active.decrementAndGet();
            }
            return null;
        }).when(wallets).materialize(anyList());
        when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
        prefetched.consume(batch, true);
        verify(ledger, times(1)).registered(eq(99L), anyList());
        assertEquals(2, peak.get());
        assertTrue(bothStarted.getCount() == 0);
        assertEquals(8, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void prefetchSharesExecutorPermitLimitAcrossConcurrentBatchesWithoutDeadlock() throws Exception {
        routeBy(user -> user % 8);
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        var reachedCap = new CountDownLatch(2);
        var byId = new ConcurrentHashMap<Long, CouponClaimMessage>();
        when(ledger.registered(eq(99L), anyList())).thenAnswer(call -> {
            int current = active.incrementAndGet();
            peak.accumulateAndGet(current, Math::max);
            reachedCap.countDown();
            try {
                reachedCap.await(2, TimeUnit.SECONDS);
                List<CouponClaimMessage> chunk = call.getArgument(1);
                return chunk.stream().map(m -> row(99, m.getId())).toList();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } finally {
                active.decrementAndGet();
            }
        });
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        doAnswer(call -> {
            int current = active.incrementAndGet();
            peak.accumulateAndGet(current, Math::max);
            try {
                Thread.yield();
                return null;
            } finally {
                active.decrementAndGet();
            }
        }).when(wallets).materialize(anyList());
        when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
        var callers = Executors.newFixedThreadPool(3);
        try {
            var batches = new ArrayList<List<CouponClaimMessage>>();
            for (int i = 0; i < 3; i++) {
                var batch = messages(100L * (i + 1), 8);
                batch.forEach(m -> byId.put(m.getId(), m));
                batches.add(batch);
            }
            var futures = batches.stream()
                    .map(batch -> callers.submit(() -> prefetched.consume(batch, true)))
                    .toList();
            for (var future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
        }
        verify(ledger, times(3)).registered(eq(99L), anyList());
        assertEquals(2, peak.get());
        assertEquals(0, reachedCap.getCount());
        assertEquals(24, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void defaultConstructorAndDisabledSwitchUsePerShardReads() {
        routeBy(user -> user % 8);
        var batch = messages(1, 8);
        var byId = indexMessages(batch);
        for (var message : batch) {
            when(ledger.registered(99, List.of(message))).thenReturn(List.of(row(99, message.getId())));
        }
        when(snapshots.decode(any())).thenAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId()));
        when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
        service.consume(batch, true);
        verify(ledger, never()).registered(99, batch);
        verify(ledger, times(8)).registered(eq(99L), anyList());
        assertEquals(8, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
    }

    @Test
    void prefetchGaugeReflectsActualSwitchValueAndIgnoresRegistrationFailures() {
        service.registerPrefetchGauge(registry);
        assertEquals(0.0, registry.get(CouponIssueDelivery.PREFETCH_GAUGE).gauge().value());
        assertEquals(0.0, registry.get(CouponIssueDelivery.PREFETCH_HIT_COUNTER)
                .tag("path", CouponIssueDelivery.PREFETCH_HIT_PATH).counter().count());
        var enabledRegistry = new SimpleMeterRegistry();
        try {
            prefetched.registerPrefetchGauge(enabledRegistry);
            assertEquals(1.0, enabledRegistry.get(CouponIssueDelivery.PREFETCH_GAUGE).gauge().value());
            assertEquals(0.0, enabledRegistry.get(CouponIssueDelivery.PREFETCH_HIT_COUNTER)
                    .tag("path", CouponIssueDelivery.PREFETCH_HIT_PATH).counter().count());
        } finally {
            enabledRegistry.close();
        }
        service.registerPrefetchGauge(null);
        var brokenRegistry = mock(io.micrometer.core.instrument.MeterRegistry.class);
        when(brokenRegistry.gauge(any(String.class), any(CouponIssueDelivery.class),
                org.mockito.ArgumentMatchers.<java.util.function.ToDoubleFunction<CouponIssueDelivery>>any()))
                .thenThrow(new IllegalStateException("registry unavailable"));
        when(brokenRegistry.counter(eq(CouponIssueDelivery.PREFETCH_HIT_COUNTER), eq("path"),
                eq(CouponIssueDelivery.PREFETCH_HIT_PATH)))
                .thenThrow(new IllegalStateException("counter unavailable"));
        prefetched.registerPrefetchGauge(brokenRegistry);
        verify(brokenRegistry).gauge(eq(CouponIssueDelivery.PREFETCH_GAUGE), eq(prefetched),
                org.mockito.ArgumentMatchers.<java.util.function.ToDoubleFunction<CouponIssueDelivery>>any());
        verify(brokenRegistry).counter(CouponIssueDelivery.PREFETCH_HIT_COUNTER, "path",
                CouponIssueDelivery.PREFETCH_HIT_PATH);
    }

    @Test
    void prefetchHitCounterCountsOnlyAttemptedPrefetchedRowsAndToleratesFailures() {
        var enabledRegistry = new SimpleMeterRegistry();
        var brokenRegistry = mock(io.micrometer.core.instrument.MeterRegistry.class);
        var brokenCounter = mock(io.micrometer.core.instrument.Counter.class);
        try {
            service.registerPrefetchGauge(registry);
            prefetched.registerPrefetchGauge(enabledRegistry);
            var hitCounter = enabledRegistry.get(CouponIssueDelivery.PREFETCH_HIT_COUNTER)
                    .tag("path", CouponIssueDelivery.PREFETCH_HIT_PATH).counter();
            assertEquals(0.0, hitCounter.count());

            routeBy(user -> user % 8);
            var batch = messages(1, 8);
            var rows = batch.stream().map(m -> row(99, m.getId())).toList();
            var byId = indexMessages(batch);
            for (var message : batch) {
                when(ledger.registered(99, List.of(message))).thenReturn(List.of(row(99, message.getId())));
            }
            doAnswer(call -> byId.get(call.<CouponIssue>getArgument(0).claimId())).when(snapshots).decode(any());
            when(ledger.confirm(eq(99L), anyList())).thenReturn(1);
            service.consume(batch, true);
            assertEquals(0.0, registry.get(CouponIssueDelivery.PREFETCH_HIT_COUNTER)
                    .tag("path", CouponIssueDelivery.PREFETCH_HIT_PATH).counter().count());

            routeBy(user -> 0);
            var singleBatch = messages(1, 4);
            var singleRows = singleBatch.stream().map(m -> row(99, m.getId())).toList();
            when(ledger.registered(99, singleBatch)).thenReturn(singleRows);
            when(ledger.confirm(99, List.of(1L, 2L, 3L, 4L))).thenReturn(4);
            prefetched.consume(singleBatch, true);
            assertEquals(0.0, hitCounter.count());

            routeBy(user -> user % 8);
            var failure = new DataAccessResourceFailureException("wallet write failed");
            when(ledger.registered(99, batch)).thenReturn(rows);
            doAnswer(call -> {
                List<CouponClaimMessage> group = call.getArgument(0);
                if (group.stream().anyMatch(m -> m.getId() == 3L)) {
                    throw failure;
                }
                return null;
            }).when(wallets).materialize(anyList());
            assertSame(failure, assertThrows(DataAccessResourceFailureException.class,
                    () -> prefetched.consume(batch, true)));
            assertEquals(8.0, hitCounter.count());

            routeBy(user -> user % 2);
            var bad = message(1);
            var goodSibling = message(3);
            var other = message(2);
            var conflictBatch = List.of(bad, goodSibling, other);
            when(ledger.registered(99, conflictBatch)).thenReturn(List.of(row(99, 1), row(99, 3), row(99, 2)));
            doThrow(new DataIntegrityViolationException("bad row")).when(ledger).registered(99, List.of(bad));
            doReturn(List.of(row(99, 3))).when(ledger).registered(99, List.of(goodSibling));
            doAnswer(call -> {
                List<CouponClaimMessage> group = call.getArgument(0);
                if (group.size() > 1 && group.stream().anyMatch(m -> m.getId() == 1L)) {
                    throw new DataIntegrityViolationException("group conflict");
                }
                return null;
            }).when(wallets).materialize(anyList());
            assertThrows(DataIntegrityViolationException.class, () -> prefetched.consume(conflictBatch, true));
            assertEquals(11.0, hitCounter.count());

            doThrow(new IllegalStateException("counter unavailable"))
                    .when(brokenCounter).increment(org.mockito.ArgumentMatchers.anyDouble());
            when(brokenRegistry.counter(CouponIssueDelivery.PREFETCH_HIT_COUNTER, "path",
                    CouponIssueDelivery.PREFETCH_HIT_PATH)).thenReturn(brokenCounter);
            prefetched.registerPrefetchGauge(brokenRegistry);
            var healthyPair = List.of(message(10), message(11));
            var pairById = indexMessages(healthyPair);
            when(ledger.registered(99, healthyPair)).thenReturn(List.of(row(99, 10), row(99, 11)));
            doAnswer(call -> pairById.get(call.<CouponIssue>getArgument(0).claimId())).when(snapshots).decode(any());
            doAnswer(call -> null).when(wallets).materialize(anyList());
            prefetched.consume(healthyPair, true);
            verify(brokenCounter, times(2)).increment(1.0);
            verify(holds).finish(row(99, 10));
            verify(holds).finish(row(99, 11));
        } finally {
            enabledRegistry.close();
        }
    }

    @Test
    void springDefaultDisablesPrefetchAndGaugeBindingIsOptional() throws Exception {
        var ctor = CouponIssueDelivery.class.getConstructor(
                CouponIssueLedger.class, CouponIssueWallet.class, CouponIssueSnapshot.class, CouponIssueHolds.class,
                CouponClaimReservations.class, UserCouponCacheService.class,
                org.springframework.data.redis.core.StringRedisTemplate.class, CouponIssueMapper.class,
                CouponIssueMetrics.class, CouponIssueShardExecutor.class, boolean.class);
        var value = ctor.getParameters()[10].getAnnotation(org.springframework.beans.factory.annotation.Value.class);
        assertEquals("${mall.coupon.issue.prefetch-keyed-enabled:false}", value.value());
        var binder = CouponIssueDelivery.class.getDeclaredMethod("bindPrefetchGauge",
                io.micrometer.core.instrument.MeterRegistry.class);
        assertEquals(false, binder.getAnnotation(org.springframework.beans.factory.annotation.Autowired.class).required());
    }

    @Test
    void clockDeferralInPrefetchedShardDefersOnlyAffectedShard() {
        routeBy(user -> user % 2);
        var deferredMessage = message(1);
        var healthyMessage = message(2);
        var batch = List.of(deferredMessage, healthyMessage);
        var deferredRow = row(99, 1);
        var healthyRow = row(99, 2);
        when(ledger.registered(99, batch)).thenReturn(List.of(deferredRow, healthyRow));
        when(snapshots.decode(deferredRow)).thenReturn(deferredMessage);
        when(snapshots.decode(healthyRow)).thenReturn(healthyMessage);
        when(ledger.confirm(99, List.of(1L))).thenThrow(new CouponIssueLedger.ConfirmationClockDeferred());
        when(ledger.confirm(99, List.of(2L))).thenReturn(1);
        when(issues.expediteClockRetry(99, List.of(1L))).thenReturn(1);
        prefetched.consume(batch, true);
        verify(ledger, times(1)).registered(eq(99L), anyList());
        verify(issues).expediteClockRetry(99, List.of(1L));
        verify(holds, never()).finish(deferredRow);
        verify(holds).finish(healthyRow);
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "delivered").counter().count());
        assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "confirmation_clock_rescheduled").counter().count());
    }

    private CouponClaimMessage keyed(long template, long user, long id) {
        var message = messageForUser(id, user);
        message.setTemplateId(template);
        var row = rowFor(message);
        when(ledger.registered(template, List.of(message))).thenReturn(List.of(row));
        when(snapshots.decode(row)).thenReturn(message);
        return message;
    }

    private void mixedWallets() {
        when(wallets.supportsGrouping()).thenReturn(true);
        routeBy(user -> new DataNode(user < 100 ? "d0" : "d1", "wallet_" + (user % 2)));
        service.configureWalletGrouping(true, registry);
    }

    @Test
    void distinctTemplatesShareEvictionAndTheWalletCommitButKeepIndependentConfirmations() {
        mixedWallets();
        var a = keyed(3, 10, 9);
        var b = keyed(4, 10, 2);
        when(ledger.confirm(3, List.of(9L))).thenReturn(1);
        when(ledger.confirm(4, List.of(2L))).thenReturn(1);
        service.consume(List.of(a, b), true);
        var order = org.mockito.Mockito.inOrder(wallets, cache, ledger);
        order.verify(wallets).materializeTogether("d0", List.of(b, a));
        order.verify(cache).evictIssuedWallet(10L);
        verify(cache, times(1)).evictIssuedWallet(10L);
        order.verify(ledger).confirm(3, List.of(9L));
        order.verify(ledger).confirm(4, List.of(2L));
        verify(wallets, never()).materialize(anyList());
        verify(holds).finish(rowFor(a));
        verify(holds).finish(rowFor(b));
        assertEquals(1, registry.get("mall.coupon.issue.wallet.combined.transactions").counter().count());
        assertEquals(2, registry.get("mall.coupon.issue.wallet.combined.rows").counter().count());
    }

    @Test
    void failedMixedEvictionRequiresEachTemplateToInvalidateBeforeItCanConfirm() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 9);
        doThrow(new IllegalStateException("batch lost")).when(cache).evictIssuedWallets(List.of(10L, 11L));
        doThrow(new IllegalStateException("identity still stale")).when(cache).evictIssuedWallet(10L);
        assertThrows(IllegalStateException.class, () -> service.consume(List.of(a, b), true));
        var order = org.mockito.Mockito.inOrder(wallets, cache, ledger);
        order.verify(wallets).materializeTogether("d0", List.of(a, b));
        order.verify(cache).evictIssuedWallets(List.of(10L, 11L));
        order.verify(cache).evictIssuedWallet(10L);
        order.verify(cache).evictIssuedWallet(11L);
        order.verify(ledger).confirm(4, List.of(9L));
        verify(ledger, never()).confirm(eq(3L), anyList());
        verify(holds, never()).finish(rowFor(a));
        assertEquals(0, registry.get("mall.coupon.issue.wallet.combined.evictions").counter().count());
    }

    @Test
    void noConfirmationOnLostWalletCommitReplyAndReplayCompletesBothTemplates() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 9);
        doThrow(new DataAccessResourceFailureException("lost reply")).doNothing()
                .when(wallets).materializeTogether("d0", List.of(a, b));
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(List.of(a, b), true));
        verify(ledger, never()).confirm(org.mockito.ArgumentMatchers.anyLong(), anyList());
        verify(holds, never()).finish(any());
        service.consume(List.of(a, b), true);
        verify(ledger).confirm(3, List.of(2L));
        verify(ledger).confirm(4, List.of(9L));
        verify(wallets, times(2)).materializeTogether("d0", List.of(a, b));
    }

    @Test
    void localConflictRetriesPerTemplateOutsideTheFailedTransaction() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 9);
        doThrow(new DataIntegrityViolationException("rollback")).when(wallets).materializeTogether("d0", List.of(a, b));
        service.consume(List.of(a, b), true);
        verify(wallets).materialize(List.of(a));
        verify(wallets).materialize(List.of(b));
        assertEquals(1, registry.get("mall.coupon.issue.wallet.combined.fallbacks").counter().count());
    }

    @Test
    void committedWalletCanConfirmOtherTemplatesWhenTheFirstConfirmationFails() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 9);
        when(ledger.confirm(3, List.of(2L))).thenThrow(new DataAccessResourceFailureException("database"));
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(List.of(a, b), true));
        verify(ledger).confirm(4, List.of(9L));
        verify(holds).finish(rowFor(b));
        verify(holds, never()).finish(rowFor(a));
        verify(wallets, never()).materialize(anyList());
    }

    @Test
    void mixedTemplatesRemainPartitionedByPhysicalDatabase() {
        mixedWallets();
        var a = keyed(3, 10, 1);
        var b = keyed(4, 10, 2);
        var c = keyed(5, 110, 3);
        var d = keyed(6, 111, 4);
        doThrow(new DataAccessResourceFailureException("one database")).when(wallets)
                .materializeTogether("d0", List.of(a, b));
        assertThrows(DataAccessResourceFailureException.class, () -> service.consume(List.of(d, b, c, a), true));
        verify(wallets).materializeTogether("d1", List.of(c, d));
        verify(ledger).confirm(5, List.of(3L));
        verify(ledger).confirm(6, List.of(4L));
        verify(ledger, never()).confirm(eq(3L), anyList());
    }

    @Test
    void deliveredRowsDoNotReenterTheWalletWhenOnlyAnotherTemplateIsPending() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 9);
        var done = rowWithKey(3, 2, 10, "k2", true);
        when(ledger.registered(3, List.of(a))).thenReturn(List.of(done));
        service.consume(List.of(a, b), true);
        verify(wallets).materializeTogether("d0", List.of(b));
        verify(ledger, never()).confirm(eq(3L), anyList());
        verify(holds).finish(done);
        verify(ledger).confirm(4, List.of(9L));
    }

    @Test
    void duplicateIdentitiesAndUnknownRoutesKeepTheEstablishedIsolationPath() {
        mixedWallets();
        var a = keyed(3, 10, 2);
        var b = keyed(4, 11, 2);
        service.consume(List.of(a, b), true);
        routeBy(Long::valueOf);
        var c = keyed(7, 12, 4);
        service.consume(List.of(a, c), true);
        verify(wallets, never()).materializeTogether(any(), anyList());
        verify(wallets, times(2)).materialize(List.of(a));
        verify(wallets).materialize(List.of(c));
    }

    private List<CouponClaimMessage> messages(long startId, int count) {
        var list = new ArrayList<CouponClaimMessage>(count);
        for (int i = 0; i < count; i++) {
            list.add(message(startId + i));
        }
        return list;
    }

    private Map<Long, CouponClaimMessage> indexMessages(List<CouponClaimMessage> batch) {
        var map = new HashMap<Long, CouponClaimMessage>(batch.size());
        for (var message : batch) {
            map.put(message.getId(), message);
        }
        return map;
    }

    private CouponClaimMessage messageForUser(long id, long userId) {
        var message = new CouponClaimMessage();
        message.setTemplateId(99L);
        message.setUserId(userId);
        message.setId(id);
        return message;
    }

    private CouponIssue rowFor(CouponClaimMessage message) {
        return new CouponIssue(message.getId(), message.getTemplateId(), message.getUserId(),
                message.getMerchantId(), "k" + message.getId(), 1, "{}", "trace", 1, false);
    }

    private CouponIssue rowWithKey(long template, long id, long userId, String key, boolean delivered) {
        return new CouponIssue(id, template, userId, null, key, 1, "{}", "trace", 1, delivered);
    }
}
