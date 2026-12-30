package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.exception.BizException;
import com.mall.common.exception.CouponClaimThrottledException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.BatchQuota;
import com.mall.coupon.mapper.CouponIssueMapper.Position;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.mapper.CouponTemplateBucketMapper.BucketRow;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongFunction;
import java.util.function.Supplier;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponIssueBatchLedgerTest {
    private final CouponTemplateMapper templates = mock();
    private final CouponIssueMapper issues = mock();
    private final CouponIssueWallet wallet = mock();
    private final CouponIssueHolds holds = mock();
    private final CouponIssueTransactions transactions = mock();
    private final CouponIssueMetrics metrics = mock();
    private final IdGenerator ids = mock();
    private final CouponIssueSnapshot snapshots = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());
    private final CouponIssueLedger ledger = new CouponIssueLedger(templates, issues, wallet, holds, snapshots,
            transactions, ids, metrics, mock());
    private final CouponTemplate template = new CouponTemplate();
    private final Request first = new Request(11, "alpha", "trace-first");
    private final Request duplicate = new Request(11, "alpha", "trace-retry");
    private final Request second = new Request(12, "alpha", "trace-second");

    @BeforeEach
    void setup() {
        template.setId(17L);
        template.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        template.setStartTime(LocalDateTime.now().minusDays(1));
        template.setEndTime(LocalDateTime.now().plusDays(1));
        template.setValidDays(1);
        template.setPerUserLimit(2);
        template.setTotal(4);
        template.setReceived(1);
        when(templates.findForPublish(17L)).thenReturn(template);
        doReturn((LongFunction<Integer>) user -> 0).when(wallet).databases();
        when(transactions.commit(any())).thenAnswer(call -> call.<Supplier<?>>getArgument(0).get());
        var sequence = new AtomicLong(100L);
        when(ids.nextId()).thenAnswer(call -> sequence.incrementAndGet());
        when(issues.insert(anyList())).thenAnswer(call -> call.<List<CouponIssue>>getArgument(0).size());
    }

    @Test
    void firstSendAfterCommitUsesTheCreatedPayloadWithoutDecodingOrResendingOnRetry() {
        var registry = new SimpleMeterRegistry();
        var operations = new CouponIssueMetrics(registry);
        var decoder = mock(CouponIssueSnapshot.class);
        KafkaTemplate<String, Object> sender = mock();
        var committed = new AtomicReference<CouponIssue>();
        when(issues.request(17L, 11L, "alpha")).thenAnswer(call -> committed.get());
        when(issues.quota(17L, 11L, "alpha")).thenReturn(new CouponIssueMapper.Quota(0L, 0L, null));
        when(issues.insert(anyList())).thenAnswer(call -> {
            committed.set(call.<List<CouponIssue>>getArgument(0).get(0));
            return 1;
        });
        when(sender.send(eq(CommonConstant.MQ_TOPIC_COUPON_ISSUE), eq("101"), any(CouponClaimMessage.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unknown outcome")));
        var requests = new CouponIssueRequests(ledger, decoder, operations, mock(), sender,
                new CouponIssueBatcher(ledger, operations, 8, 16, 5000));
        try {
            UserContext.set(11L);
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.reuse-created-dispatch", "true"), registry);
            var receipt = requests.accept(17L, "alpha");
            assertEquals(receipt, requests.accept(17L, "alpha"));
            assertEquals(committed.get().receipt(), receipt);
            verifyNoInteractions(decoder);
            verify(sender).send(CommonConstant.MQ_TOPIC_COUPON_ISSUE, "101", snapshots.decode(committed.get()));
            assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_created").counter().count());
            assertEquals(1, registry.get("mall.coupon.issue.operations").tag("outcome", "dispatch_failed").counter().count());
        } finally {
            UserContext.clear();
            registry.close();
        }
    }

    @Test
    void onlyTheCommittedCreatorOwnsTheInitialMessageAndCopiesCannotBorrowIt() {
        var registry = new SimpleMeterRegistry();
        try {
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.reuse-created-dispatch", "true"), registry);
            var rows = ledger.acceptBatch(17, List.of(first, second, duplicate));
            var creator = rows.get(0).result();
            var other = rows.get(1).result();
            var repeated = rows.get(2).result();
            assertThrows(DataIntegrityViolationException.class,
                    () -> new CouponIssueLedger.Acceptance(other.issue(), true, creator.first()));
            assertThrows(DataIntegrityViolationException.class,
                    () -> new CouponIssueLedger.Acceptance(creator.issue(), false, creator.first()));
            assertFalse(repeated.created());
            assertNull(repeated.takeCreated());
            var message = creator.takeCreated();
            assertEquals(snapshots.decode(creator.issue()), message);
            assertEquals(snapshots.decode(other.issue()), other.takeCreated());
            message.setCouponName("mutated after send");
            assertNull(creator.takeCreated());
            assertEquals(template.getName(), snapshots.decode(creator.issue()).getCouponName());
        } finally {
            registry.close();
        }
    }

    @Test
    void internalAndDisabledAdmissionNeverShareTheFirstSendObject() {
        var control = ledger.acceptBatch(17, List.of(first, second));
        assertNull(control.get(0).result().takeCreated());
        var registry = new SimpleMeterRegistry();
        try {
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.reuse-created-dispatch", "true"), registry);
            var legacy = ledger.acceptBatch(17, List.of(new Request(12, "!legacy", "unkeyed")));
            assertNull(legacy.get(0).result().takeCreated());
        } finally {
            registry.close();
        }
    }

    @Test
    void internallyGeneratedKeysRetainMapperSemanticsForTheWholeBatch() {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        var internal = new Request(12, "!legacy", "unkeyed");
        var result = ledger.acceptBatch(17, List.of(first, internal));
        assertTrue(result.get(0).result().created());
        assertTrue(result.get(1).result().created());
        verify(issues).insert(anyList());
        verify(issues, times(2)).requests(eq(17L), anyList());
        verify(store, never()).insert(anyList());
        verify(store, never()).find(eq(17L), anyList());
    }

    @Test
    void preparedLookupRechecksUnderLockAndNeverAcknowledgesAShortInsert() {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        var keys = List.of(new RequestKey(11, "alpha"), new RequestKey(12, "alpha"));
        when(store.find(17, keys)).thenReturn(List.of());
        when(store.insert(anyList())).thenReturn(1);
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                () -> ledger.acceptBatch(17, List.of(first, duplicate, second)));
        verify(store, times(2)).find(17, keys);
        verify(store).insert(anyList());
        verify(issues, never()).insert(anyList());
        verifyNoInteractions(holds);
    }

    @Test
    void slowWalletReadDoesNotHoldUpDeliveryAndAdmissionRechecksQuotaUnderLock() throws Exception {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var confirmed = new AtomicBoolean();
        var batcher = new CouponIssueBatcher(ledger, metrics, 16, 32, 5000);
        when(wallet.counts(17L, List.of(11L))).thenAnswer(call -> {
            entered.countDown();
            assertTrue(resume.await(8, TimeUnit.SECONDS));
            return Map.of();
        });
        when(templates.lockForConfirmation(17L)).thenReturn(17L);
        when(issues.confirm(17L, List.of(71L))).thenReturn(1);
        when(templates.incrReceivedBy(17L, 1)).thenAnswer(call -> {
            confirmed.set(true);
            return 1;
        });
        when(issues.quota(17L, 11L, "alpha")).thenAnswer(call -> {
            assertTrue(confirmed.get());
            return new CouponIssueMapper.Quota(0L, 2L, null);
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            var acceptance = pool.submit(() -> batcher.accept(17L, 11L, "alpha", CouponClaimThrottledException::new));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var delivery = pool.submit(() -> ledger.confirm(17L, List.of(71L)));
            assertEquals(1, delivery.get(2, TimeUnit.SECONDS));
            assertFalse(acceptance.isDone());
            verify(templates, never()).findForPublish(17L);
            resume.countDown();
            var error = assertThrows(ExecutionException.class, () -> acceptance.get(3, TimeUnit.SECONDS));
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), ((BizException) error.getCause()).getCode());
            verify(issues, never()).insert(anyList());
            verifyNoInteractions(holds);
            assertEquals(0, batcher.inflight());
        } finally {
            resume.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void confirmCanRunWhileWalletIsReadingButMustWaitForAnAdmissionWriteToCommit() throws Exception {
        var beforeCommit = new CountDownLatch(1);
        var commit = new CountDownLatch(1);
        var inWrite = new AtomicBoolean();
        var admission = new AtomicBoolean(true);
        when(issues.quota(17L, 11L, "alpha")).thenReturn(new CouponIssueMapper.Quota(0L, 0L, null));
        doAnswer(call -> {
            if (!admission.getAndSet(false)) {
                assertFalse(inWrite.get());
                return call.<Supplier<?>>getArgument(0).get();
            }
            inWrite.set(true);
            Object result = call.<Supplier<?>>getArgument(0).get();
            beforeCommit.countDown();
            assertTrue(commit.await(5, TimeUnit.SECONDS));
            inWrite.set(false);
            return result;
        }).when(transactions).commit(any());
        when(templates.lockForConfirmation(17L)).thenReturn(17L);
        when(issues.confirm(17L, List.of(71L))).thenReturn(1);
        when(templates.incrReceivedBy(17L, 1)).thenReturn(1);
        var batcher = new CouponIssueBatcher(ledger, metrics, 16, 32, 5000);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var accept = pool.submit(() -> batcher.accept(17L, 11L, "alpha", CouponClaimThrottledException::new));
            assertTrue(beforeCommit.await(3, TimeUnit.SECONDS));
            var confirm = pool.submit(() -> ledger.confirm(17L, List.of(71L)));
            awaitConfirmations(ledger, 1);
            verify(templates, never()).lockForConfirmation(17L);
            commit.countDown();
            assertTrue(accept.get(3, TimeUnit.SECONDS).created());
            assertEquals(1, confirm.get(3, TimeUnit.SECONDS));
        } finally {
            commit.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private CouponIssueBatchStore enablePreflight() {
        return enablePreflight(new MockEnvironment(), new SimpleMeterRegistry());
    }

    private CouponIssueBatchStore enablePreflight(MockEnvironment environment, SimpleMeterRegistry registry) {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        when(store.sharesWallet(wallet)).thenReturn(true);
        ledger.attachBatchStore(store);
        ledger.configureBatchQuota(environment.withProperty("mall.coupon.issue.batch-quota-read", "true")
                .withProperty("mall.coupon.issue.combined-preflight", "true"), registry);
        return store;
    }

    private CouponIssueBatchStore enableSinglePreflight(SimpleMeterRegistry registry) {
        var environment = new MockEnvironment().withProperty("mall.coupon.issue.single-preflight", "true");
        var store = enablePreflight(environment, registry);
        when(store.singleMysql()).thenReturn(true);
        return store;
    }

    @Test
    void singleReadRetainsWalletFloorAndFallsBackToTheExactKeyAfterIssuance() {
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableSinglePreflight(meters);
            when(store.freshWallet(17L, List.of(11L))).thenReturn(Optional.of(Map.of(11L, 1L)))
                    .thenReturn(Optional.empty());
            when(issues.quota(17L, 11L, "alpha")).thenReturn(new CouponIssueMapper.Quota(0L, 0L, null));
            when(store.insert(anyList())).thenReturn(1);
            var firstClaim = ledger.accept(17L, 11L, "alpha");
            assertTrue(firstClaim.created());
            assertEquals(2L, firstClaim.issue().userOrdinal());
            verify(issues, never()).request(17L, 11L, "alpha");
            when(issues.request(17L, 11L, "alpha")).thenReturn(firstClaim.issue());
            var replay = ledger.accept(17L, 11L, "alpha");
            assertFalse(replay.created());
            assertSame(firstClaim.issue(), replay.issue());
            verify(issues).request(17L, 11L, "alpha");
            verify(templates).findForPublish(17L);
            verify(holds).reserve(firstClaim.issue(), 2, 3L);
            verify(store).insert(List.of(firstClaim.issue()));
            verifyNoInteractions(wallet);
            assertEquals(1, meters.get("mall.coupon.issue.single.preflight.enabled").gauge().value());
            assertEquals(1, meters.get("mall.coupon.issue.single.preflight.hits").counter().count());
            assertEquals(1, meters.get("mall.coupon.issue.preflight.requests").tag("outcome", "fresh").counter().count());
            assertEquals(1, meters.get("mall.coupon.issue.preflight.requests").tag("outcome", "history").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void twoNegativeSingleReadsStillReserveOnlyOnceWhenTheSameKeyRaces() throws Exception {
        var meters = new SimpleMeterRegistry();
        var pool = Executors.newFixedThreadPool(2);
        try {
            var store = enableSinglePreflight(meters);
            var bothRead = new CountDownLatch(2);
            var issued = new AtomicReference<CouponIssue>();
            when(store.freshWallet(17L, List.of(11L))).thenAnswer(call -> {
                bothRead.countDown();
                assertTrue(bothRead.await(5, TimeUnit.SECONDS));
                return Optional.of(Map.of());
            });
            when(issues.quota(17L, 11L, "alpha")).thenAnswer(call -> {
                var current = issued.get();
                return current == null ? new CouponIssueMapper.Quota(0L, 0L, null)
                        : new CouponIssueMapper.Quota(1L, 1L, current.claimId());
            });
            when(issues.request(17L, 11L, "alpha")).thenAnswer(call -> issued.get());
            when(store.insert(anyList())).thenAnswer(call -> {
                assertTrue(issued.compareAndSet(null, call.<List<CouponIssue>>getArgument(0).get(0)));
                return 1;
            });
            var a = pool.submit(() -> ledger.accept(17L, 11L, "alpha"));
            var b = pool.submit(() -> ledger.accept(17L, 11L, "alpha"));
            var left = a.get(10, TimeUnit.SECONDS);
            var right = b.get(10, TimeUnit.SECONDS);
            assertSame(issued.get(), left.issue());
            assertSame(left.issue(), right.issue());
            assertTrue(left.created() != right.created());
            verify(templates, times(2)).findForPublish(17L);
            verify(issues, times(2)).quota(17L, 11L, "alpha");
            verify(issues).request(17L, 11L, "alpha");
            verify(holds).reserve(issued.get(), 2, 3L);
            verify(store).insert(anyList());
            verifyNoInteractions(wallet);
            assertEquals(2, meters.get("mall.coupon.issue.single.preflight.hits").counter().count());
        } finally {
            pool.shutdownNow();
            meters.close();
        }
    }

    @Test
    void singleReadRejectsCorruptionButRechecksOtherKeysWhenHistoryOrReadFailureIsReported() {
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableSinglePreflight(meters);
            when(store.freshWallet(17L, List.of(11L))).thenThrow(new DataIntegrityViolationException("bad count"))
                    .thenThrow(new DataAccessResourceFailureException("unavailable")).thenReturn(Optional.empty());
            assertThrows(DataIntegrityViolationException.class, () -> ledger.accept(17L, 11L, "other"));
            verifyNoInteractions(issues, templates, wallet, holds);
            when(wallet.counts(17L, List.of(11L))).thenReturn(Map.of(11L, 2L));
            when(issues.quota(17L, 11L, "other")).thenReturn(new CouponIssueMapper.Quota(0L, 1L, null));
            for (int i = 0; i < 2; i++) {
                var refusal = assertThrows(BizException.class, () -> ledger.accept(17L, 11L, "other"));
                assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), refusal.getCode());
            }
            verify(issues, times(2)).request(17L, 11L, "other");
            verify(wallet, times(2)).counts(17L, List.of(11L));
            verify(issues, times(2)).quota(17L, 11L, "other");
            verifyNoInteractions(holds);
            assertEquals(0, meters.get("mall.coupon.issue.single.preflight.hits").counter().count());
            assertEquals(1, meters.get("mall.coupon.issue.preflight.requests").tag("outcome", "failed").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void singleReadRequiresExplicitSelectionAnIndependentExternalKeyAndOneSharedMysql() {
        var meters = new SimpleMeterRegistry();
        try {
            var config = new MockEnvironment();
            var store = enablePreflight(config, meters);
            when(store.singleMysql()).thenReturn(true);
            var gauge = meters.get("mall.coupon.issue.single.preflight.enabled").gauge();
            var original = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "old", 0, false);
            when(issues.request(17L, 11L, "alpha")).thenReturn(original);
            var internal = new CouponIssue(91, 17, 11, null, "!internal", 2, "{}", "old", 0, false);
            when(issues.request(17L, 11L, "!internal")).thenReturn(internal);
            assertEquals(0, gauge.value());
            assertSame(original, ledger.accept(17L, 11L, "alpha").issue());
            ledger.configureBatchQuota(config.withProperty("mall.coupon.issue.single-preflight", "true"), meters);
            assertEquals(1, gauge.value());
            assertSame(internal, ledger.accept(17L, 11L, "!internal").issue());
            boolean active = TransactionSynchronizationManager.isActualTransactionActive();
            try {
                TransactionSynchronizationManager.setActualTransactionActive(true);
                assertSame(original, ledger.accept(17L, 11L, "alpha").issue());
            } finally {
                TransactionSynchronizationManager.setActualTransactionActive(active);
            }
            when(store.sharesWallet(wallet)).thenReturn(false);
            assertEquals(0, gauge.value());
            assertSame(original, ledger.accept(17L, 11L, "alpha").issue());
            when(store.sharesWallet(wallet)).thenReturn(true);
            when(store.singleMysql()).thenReturn(false);
            assertEquals(0, gauge.value());
            assertSame(original, ledger.accept(17L, 11L, "alpha").issue());
            when(store.singleMysql()).thenReturn(true);
            twoBuckets(ledger);
            assertEquals(0, gauge.value());
            assertSame(original, ledger.accept(17L, 11L, "alpha").issue());
            verify(store, never()).freshWallet(anyLong(), anyList());
            verifyNoInteractions(wallet, holds);
        } finally {
            meters.close();
        }
    }

    private CouponTemplateBuckets twoBuckets(CouponIssueLedger target) {
        var buckets = mock(CouponTemplateBuckets.class);
        when(buckets.enabled()).thenReturn(true);
        when(buckets.bucketCount()).thenReturn(2);
        when(buckets.bucketOf(anyLong())).thenAnswer(call -> Math.floorMod(call.<Long>getArgument(0), 2));
        when(buckets.ensureProvisioned(17L)).thenReturn(true);
        when(templates.findReadOnly(17L)).thenReturn(template);
        target.attachTemplateBuckets(buckets);
        return buckets;
    }

    @Test
    void stripedPreflightBindsOrdinalsAfterAcquiringTheBucketAndOnlyPublishesTheCreator() {
        var store = enablePreflight();
        var buckets = twoBuckets(ledger);
        var meter = new SimpleMeterRegistry();
        try {
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true")
                    .withProperty("mall.coupon.issue.combined-preflight", "true")
                    .withProperty("mall.coupon.issue.reuse-created-dispatch", "true"), meter);
            var buyers = List.of(11L, 13L);
            when(store.freshWallet(17L, buyers)).thenReturn(Optional.of(Map.of(13L, 1L)));
            when(buckets.reserveQuota(17, 1, 2)).thenReturn(1);
            when(store.bucketPositions(17L, buyers)).thenReturn(List.of());
            when(store.insert(anyList())).thenReturn(2);
            var decisions = ledger.acceptBucketBatch(17L, 1, List.of(first, duplicate, new Request(13, "beta", "t")));
            var original = decisions.get(0).result();
            var replay = decisions.get(1).result();
            assertTrue(original.created());
            assertFalse(replay.created());
            assertSame(original.issue(), replay.issue());
            assertEquals(snapshots.decode(original.issue()), original.takeCreated());
            assertNull(original.takeCreated());
            assertNull(replay.takeCreated());
            assertEquals(2, decisions.get(2).result().issue().userOrdinal());
            var order = inOrder(store, buckets, templates);
            order.verify(store).freshWallet(17L, buyers);
            order.verify(buckets).reserveQuota(17, 1, 2);
            order.verify(templates).findReadOnly(17L);
            order.verify(store).bucketPositions(17L, buyers);
            order.verify(store).insert(anyList());
            verify(store, never()).find(anyLong(), anyList());
            verify(wallet, never()).counts(anyLong(), anyList());
            verify(issues, never()).positions(anyLong(), anyList());
        } finally {
            meter.close();
        }
    }

    @Test
    void wideAdmissionEvidenceCountsOnlyBatchesThatNeededMoreThanSixtyFourSlots() {
        var meters = new SimpleMeterRegistry();
        try {
            var metrics = new CouponIssueMetrics(meters);
            for (int size : List.of(1, 64, 65, 128)) {
                metrics.admissionBatch(size);
            }
            var wide = meters.get("mall.coupon.issue.batch.wide").tag("threshold", "64").summary();
            assertEquals(2, wide.count());
            assertEquals(193, wide.totalAmount());
            assertEquals(4, meters.get("mall.coupon.issue.batch.size").tag("phase", "admission").summary().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void directViewOnlySkipsOrdinalsWhenNoBuyerHasHistoryUnderTheBucketLock() {
        var store = enablePreflight();
        var buckets = twoBuckets(ledger);
        var buyers = List.of(11L, 13L);
        var meters = new SimpleMeterRegistry();
        try {
            configureBucketView(meters);
            when(store.freshWallet(17L, buyers)).thenReturn(Optional.of(Map.of(13L, 1L)));
            when(buckets.reserveQuota(17L, 1, 2)).thenReturn(1);
            when(store.bucketView(17L, buyers)).thenReturn(new CouponIssueBatchStore.BucketView(template, false));
            when(store.insert(anyList())).thenReturn(2);
            var outcomes = ledger.acceptBucketBatch(17, 1, List.of(first, duplicate, new Request(13, "beta", "t")));
            assertTrue(outcomes.get(0).result().created());
            assertFalse(outcomes.get(1).result().created());
            assertEquals(2L, outcomes.get(2).result().issue().userOrdinal());
            var sequence = inOrder(buckets, store);
            sequence.verify(buckets).reserveQuota(17L, 1, 2);
            sequence.verify(store).bucketView(17L, buyers);
            sequence.verify(store).insert(anyList());
            verify(templates, never()).findReadOnly(anyLong());
            verify(store, never()).bucketPositions(anyLong(), anyList());
        } finally {
            meters.close();
        }
    }

    private void configureBucketView(SimpleMeterRegistry meters) {
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true")
                .withProperty("mall.coupon.issue.combined-preflight", "true")
                .withProperty("mall.coupon.issue.combined-bucket-view", "true"), meters);
    }

    @Test
    void readGaugesFollowLiveDependenciesAndRejectShardedConfiguration() {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        when(store.sharesWallet(wallet)).thenReturn(true);
        var meters = new SimpleMeterRegistry();
        try {
            var options = fusedEnvironment().withProperty("mall.coupon.issue.prepared-delivery-read", "true");
            ledger.configureBatchQuota(options, meters);
            var view = meters.get("mall.coupon.issue.ledger.bucket.view.enabled").gauge();
            var prepared = meters.get("mall.coupon.issue.ledger.delivery.prepared").gauge();
            assertEquals(0, view.value());
            assertEquals(0, prepared.value());
            ledger.attachBatchStore(store);
            assertEquals(0, view.value());
            assertEquals(1, prepared.value());
            twoBuckets(ledger);
            assertEquals(1, view.value());
            when(store.sharesWallet(wallet)).thenReturn(false);
            assertEquals(0, view.value());
            assertEquals(1, prepared.value());
            options.setActiveProfiles("sharding");
            ledger.configureBatchQuota(options, meters);
            assertEquals(0, view.value());
            assertEquals(0, prepared.value());
        } finally {
            meters.close();
        }
    }

    private static MockEnvironment fusedEnvironment() {
        return new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true")
                .withProperty("mall.coupon.issue.combined-preflight", "true")
                .withProperty("mall.coupon.issue.combined-bucket-view", "true")
                .withProperty("mall.coupon.issue.fused-bucket-preflight", "true")
                .withProperty("mall.coupon.issue.reuse-created-dispatch", "true");
    }

    private CouponIssueBatchStore enableFused(SimpleMeterRegistry meters, CouponTemplateBuckets buckets) {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        when(store.sharesWallet(wallet)).thenReturn(true);
        when(store.singleMysql()).thenReturn(true);
        when(buckets.isProvisioned(17L)).thenReturn(true);
        ledger.attachBatchStore(store);
        ledger.configureBatchQuota(fusedEnvironment(), meters);
        return store;
    }

    private static double fusedRequests(SimpleMeterRegistry meters, String outcome) {
        return meters.get("mall.coupon.issue.fused.bucket.requests").tag("outcome", outcome).counter().count();
    }

    @Test
    void fusedReadFollowsReservationAndPreservesDistinctKeysOrdinalsAndDispatch() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            var buyers = List.of(11L, 13L);
            when(buckets.reserveQuota(17, 1, 3)).thenReturn(1);
            when(store.fusedBucketView(17, buyers)).thenReturn(new CouponIssueBatchStore.BucketView(template, false, false));
            when(store.insert(anyList())).thenReturn(3);
            var results = ledger.acceptBucketBatch(17, 1, List.of(first, new Request(13, "alpha", "peer"), new Request(11, "beta", "t")));
            var rows = results.stream().map(result -> result.result().issue()).toList();
            assertEquals(List.of(1L, 1L, 2L), rows.stream().map(CouponIssue::userOrdinal).toList());
            for (var outcome : results) {
                var acceptance = outcome.result();
                assertTrue(acceptance.created());
                assertEquals(snapshots.decode(acceptance.issue()), acceptance.takeCreated());
                assertNull(acceptance.takeCreated());
            }
            var order = inOrder(transactions, buckets, store, holds);
            order.verify(transactions).commit(any());
            order.verify(buckets).reserveQuota(17, 1, 3);
            order.verify(store).fusedBucketView(17, buyers);
            order.verify(store).insert(rows);
            order.verify(holds).reserveBatch(rows, 2, 3L);
            verify(store, never()).freshWallet(anyLong(), anyList());
            verify(store, never()).find(anyLong(), anyList());
            verify(store, never()).bucketView(anyLong(), anyList());
            verify(store, never()).bucketPositions(anyLong(), anyList());
            verifyNoInteractions(templates, wallet, issues);
            assertEquals(1, meters.get("mall.coupon.issue.fused.bucket.enabled").gauge().value());
            assertEquals(3, meters.get("mall.coupon.issue.preflight.requests").tag("outcome", "fresh").counter().count());
            assertEquals(3, fusedRequests(meters, "fresh"));
            assertEquals(0, fusedRequests(meters, "history"));
            assertEquals(0, fusedRequests(meters, "fallback"));
        } finally {
            meters.close();
        }
    }

    @Test
    void fusedHistoryRollsBackBeforeReplayAndRereadsTheRemainingWalletInANewAttempt() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            var row = new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, true);
            var rolledBack = new AtomicBoolean();
            doAnswer(call -> {
                try {
                    return call.<Supplier<?>>getArgument(0).get();
                } catch (RuntimeException failure) {
                    rolledBack.set(true);
                    throw failure;
                }
            }).when(transactions).commit(any());
            when(buckets.reserveQuota(17, 1, 2)).thenReturn(1);
            when(store.fusedBucketView(17, List.of(11L, 13L))).thenReturn(new CouponIssueBatchStore.BucketView(template, true, true));
            when(store.find(eq(17L), anyList())).thenAnswer(call -> {
                assertTrue(rolledBack.get());
                return List.of(row);
            });
            when(wallet.counts(17L, List.of(13L))).thenReturn(Map.of(13L, 1L));
            when(buckets.lockBucket(17, 1)).thenReturn(new BucketRow(17L, 1, 3, 1, 1));
            when(buckets.reserveQuota(17, 1, 1)).thenReturn(1);
            when(store.insert(anyList())).thenReturn(1);
            var results = ledger.acceptBucketBatch(17, 1, List.of(first, new Request(13, "beta", "t")));
            assertSame(row, results.get(0).result().issue());
            assertFalse(results.get(0).result().created());
            assertNull(results.get(0).result().takeCreated());
            var other = results.get(1).result().issue();
            assertEquals(2, other.userOrdinal());
            var order = inOrder(transactions, store, wallet, buckets, templates, holds);
            order.verify(transactions).commit(any());
            order.verify(store).fusedBucketView(17, List.of(11L, 13L));
            order.verify(store).find(17L, List.of(new RequestKey(11, "alpha"), new RequestKey(13, "beta")));
            order.verify(wallet).counts(17, List.of(13L));
            order.verify(transactions).commit(any());
            order.verify(buckets).lockBucket(17, 1);
            order.verify(templates).findReadOnly(17);
            order.verify(store).bucketPositions(17, List.of(13L));
            order.verify(buckets).reserveQuota(17, 1, 1);
            order.verify(store).insert(List.of(other));
            order.verify(holds).reserve(other, 2, 3L);
            assertEquals(2, fusedRequests(meters, "history"));
            assertEquals(0, fusedRequests(meters, "fresh"));
        } finally {
            meters.close();
        }
    }

    @Test
    void walletOnlyHistoryCannotBypassThePersonalLimit() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            when(buckets.reserveQuota(17, 1, 1)).thenReturn(1);
            when(store.fusedBucketView(17, List.of(11L))).thenReturn(new CouponIssueBatchStore.BucketView(template, false, true));
            when(wallet.counts(17L, List.of(11L))).thenReturn(Map.of(11L, 2L));
            when(buckets.lockBucket(17, 1)).thenReturn(new BucketRow(17L, 1, 3, 1, 1));
            var refusal = assertThrows(BizException.class, () -> ledger.acceptBucket(17, 1, first));
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), refusal.getCode());
            verify(transactions, times(2)).commit(any());
            verify(wallet).counts(17L, List.of(11L));
            verify(store, never()).insert(anyList());
            verifyNoInteractions(holds);
            assertEquals(1, fusedRequests(meters, "history"));
            assertEquals(0, fusedRequests(meters, "fresh"));
        } finally {
            meters.close();
        }
    }

    @Test
    void fusedShortageNeverOpensAReadViewBeforeTheLockAndRereadsAfterBorrow() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            when(buckets.autoRebalanceEnabled()).thenReturn(true);
            when(buckets.reserveQuota(17, 1, 1)).thenReturn(0, 1);
            when(buckets.lockBucket(17, 1)).thenReturn(new BucketRow(17, 1, 1, 1, 1));
            when(buckets.borrowForBucket(17, 1, 1)).thenReturn(1);
            when(wallet.counts(17L, List.of(11L))).thenReturn(Map.of(), Map.of(11L, 1L));
            when(store.bucketView(17, List.of(11L))).thenReturn(new CouponIssueBatchStore.BucketView(template, false));
            when(store.insert(anyList())).thenReturn(1);
            assertEquals(2, ledger.acceptBucket(17, 1, first).issue().userOrdinal());
            var order = inOrder(store, wallet, buckets);
            order.verify(buckets).reserveQuota(17, 1, 1);
            order.verify(store).find(eq(17L), anyList());
            order.verify(wallet).counts(17, List.of(11L));
            order.verify(buckets).lockBucket(17, 1);
            order.verify(buckets).borrowForBucket(17, 1, 1);
            order.verify(wallet).counts(17, List.of(11L));
            order.verify(buckets).reserveQuota(17, 1, 1);
            order.verify(store).bucketView(17, List.of(11L));
            verify(store, never()).fusedBucketView(anyLong(), anyList());
            verify(store, never()).freshWallet(anyLong(), anyList());
            assertEquals(1, fusedRequests(meters, "fallback"));
            assertEquals(0, fusedRequests(meters, "fresh"));
        } finally {
            meters.close();
        }
    }

    @Test
    void fusedPreflightRequiresProvisionedOriginalKeysAndASharedSingleMysqlDatabase() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            var old = new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, true);
            when(store.find(eq(17L), anyList())).thenReturn(List.of(old));
            when(buckets.isProvisioned(17L)).thenReturn(false, true);
            assertSame(old, ledger.acceptBucket(17, 1, first).issue());
            var pair = ledger.acceptBucketBatch(17, 1, List.of(first, duplicate));
            assertSame(old, pair.get(0).result().issue());
            assertSame(old, pair.get(1).result().issue());
            when(store.singleMysql()).thenReturn(false);
            assertSame(old, ledger.acceptBucket(17, 1, first).issue());
            when(store.singleMysql()).thenReturn(true);
            when(store.sharesWallet(wallet)).thenReturn(false);
            assertSame(old, ledger.acceptBucket(17, 1, first).issue());
            when(store.sharesWallet(wallet)).thenReturn(true);
            var routed = fusedEnvironment();
            routed.setActiveProfiles("sharding");
            ledger.configureBatchQuota(routed, meters);
            assertSame(old, ledger.acceptBucket(17, 1, first).issue());
            assertEquals(0, meters.get("mall.coupon.issue.fused.bucket.enabled").gauge().value());
            verify(store, never()).fusedBucketView(anyLong(), anyList());
            verifyNoInteractions(transactions, holds);
        } finally {
            meters.close();
        }
    }

    @Test
    void unavailableTemplateIsRecheckedAfterTheFusedReservationRollsBack() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            when(buckets.reserveQuota(17, 1, 1)).thenReturn(1);
            when(store.fusedBucketView(17, List.of(11L))).thenReturn(new CouponIssueBatchStore.BucketView(null, false));
            when(buckets.lockBucket(17, 1)).thenReturn(new BucketRow(17, 1, 3, 1, 1));
            template.setStatus(CouponEnums.TEMPLATE_ENDED);
            assertEquals(ResultCode.COUPON_ENDED.getCode(),
                    assertThrows(BizException.class, () -> ledger.acceptBucket(17, 1, first)).getCode());
            verify(transactions, times(2)).commit(any());
            verify(templates).findReadOnly(17);
            verify(store, never()).insert(anyList());
            verifyNoInteractions(holds);
            assertEquals(1, fusedRequests(meters, "fallback"));
            assertEquals(0, meters.get("mall.coupon.issue.preflight.requests").tag("outcome", "fresh").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void fusedConflictsAndUnknownRedisOrCommitResultsNeverTriggerAnotherAttempt() {
        var buckets = twoBuckets(ledger);
        var meters = new SimpleMeterRegistry();
        try {
            var store = enableFused(meters, buckets);
            when(buckets.reserveQuota(17, 1, 1)).thenReturn(1);
            when(store.fusedBucketView(17, List.of(11L))).thenReturn(new CouponIssueBatchStore.BucketView(template, false));
            var conflict = new DataIntegrityViolationException("duplicate ordinal");
            var unknownHold = new DataAccessResourceFailureException("unknown hold");
            var unknownCommit = new TransactionSystemException("unknown commit");
            when(store.insert(anyList())).thenThrow(conflict).thenReturn(1);
            doThrow(unknownHold).doNothing().when(holds).reserve(any(), eq(2), eq(3L));
            doAnswer(call -> {
                call.<Supplier<?>>getArgument(0).get();
                throw unknownCommit;
            }).when(transactions).commit(any());
            for (var failure : List.of(conflict, unknownHold, unknownCommit)) {
                assertSame(failure, assertThrows(RuntimeException.class, () -> ledger.acceptBucket(17, 1, first)));
            }
            verify(transactions, times(3)).commit(any());
            verify(store, times(3)).insert(anyList());
            verify(holds, times(2)).reserve(any(), eq(2), eq(3L));
            verify(buckets, never()).lockBucket(17, 1);
            verify(store, never()).find(anyLong(), anyList());
            verifyNoInteractions(wallet);
            assertEquals(0, fusedRequests(meters, "fallback"));
            assertEquals(0, fusedRequests(meters, "fresh"));
        } finally {
            meters.close();
        }
    }

    @Test
    void bucketViewDetectsAConcurrentCommitAndIsNotReusedAfterRollback() {
        var store = enablePreflight();
        var buckets = twoBuckets(ledger);
        var row = new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, true);
        var meters = new SimpleMeterRegistry();
        try {
            configureBucketView(meters);
            when(store.freshWallet(17L, List.of(11L))).thenReturn(Optional.of(Map.of()));
            when(buckets.reserveQuota(17L, 1, 1)).thenReturn(1);
            when(buckets.lockBucket(17L, 1)).thenReturn(new BucketRow(17, 1, 1, 1, 1));
            when(store.bucketView(17L, List.of(11L))).thenReturn(new CouponIssueBatchStore.BucketView(template, true));
            when(store.bucketPositions(17L, List.of(11L))).thenReturn(List.of(new Position(11, 1)));
            when(store.find(17L, List.of(new RequestKey(11, "alpha")))).thenReturn(List.of(row));
            var accepted = ledger.acceptBucket(17, 1, first);
            assertSame(row, accepted.issue());
            assertFalse(accepted.created());
            verify(transactions, times(2)).commit(any());
            verify(store).bucketView(17L, List.of(11L));
            verify(templates).findReadOnly(17L);
            verify(store, times(2)).bucketPositions(17L, List.of(11L));
            verify(store, never()).insert(anyList());
            verifyNoInteractions(holds);
        } finally {
            meters.close();
        }
    }

    @Test
    void concurrentBucketReplaySurvivesRollbackAndLockedReread() {
        var store = enablePreflight();
        var buckets = twoBuckets(ledger);
        var row = new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, true);
        when(store.freshWallet(17L, List.of(11L))).thenReturn(Optional.of(Map.of()));
        when(buckets.reserveQuota(17L, 1, 1)).thenReturn(1);
        when(buckets.lockBucket(17L, 1)).thenReturn(new BucketRow(17, 1, 1, 1, 1));
        when(store.bucketPositions(17, List.of(11L))).thenReturn(List.of(new Position(11, 1)));
        when(store.find(17L, List.of(new RequestKey(11, "alpha")))).thenReturn(List.of(row));
        var accepted = ledger.acceptBucket(17, 1, first);
        assertSame(row, accepted.issue());
        assertFalse(accepted.created());
        assertNull(accepted.takeCreated());
        verify(transactions, times(2)).commit(any());
        verify(buckets).lockBucket(17L, 1);
        verify(store, times(2)).bucketPositions(17, List.of(11L));
        verify(store, never()).insert(anyList());
        verifyNoInteractions(holds);
    }

    @Test
    void bucketBorrowNeverReusesTheFirstWalletSnapshot() {
        var store = enablePreflight();
        var buckets = twoBuckets(ledger);
        when(buckets.autoRebalanceEnabled()).thenReturn(true);
        when(store.freshWallet(17, List.of(11L))).thenReturn(Optional.of(Map.of()));
        when(buckets.reserveQuota(17, 1, 1)).thenReturn(0, 1);
        when(buckets.lockBucket(17, 1)).thenReturn(new BucketRow(17, 1, 1, 1, 1));
        when(buckets.borrowForBucket(17, 1, 1)).thenReturn(1);
        when(wallet.counts(17L, List.of(11L))).thenReturn(Map.of(11L, 1L));
        when(store.insert(anyList())).thenReturn(1);
        var decision = ledger.acceptBucket(17L, 1, first);
        assertEquals(2, decision.issue().userOrdinal());
        verify(store).freshWallet(17L, List.of(11L));
        verify(wallet).counts(17L, List.of(11L));
        verify(store).insert(anyList());
    }

    @Test
    void bucketConfirmationChecksOwnersAndFallsBackOnPartialJdbcCredit() {
        var store = enablePreflight();
        var target = new CouponIssueLedger(templates, issues, wallet, holds, snapshots, transactions, ids, metrics, mock(), true);
        var buckets = twoBuckets(target);
        target.attachBatchStore(store);
        var meters = new SimpleMeterRegistry();
        try {
            target.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true")
                    .withProperty("mall.coupon.issue.combined-preflight", "true"), meters);
            var row = new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, false);
            when(templates.incrReceivedBy(17L, 1)).thenReturn(1);
            when(buckets.tryConfirmByUsers(17L, List.of(11L))).thenReturn(true);
            when(store.confirm(17L, List.of(57L))).thenReturn(1, 0);
            assertEquals(1, target.confirmIssues(17, List.of(row)));
            var order = inOrder(templates, store, buckets);
            order.verify(templates).incrReceivedBy(17L, 1);
            order.verify(store).confirm(17L, List.of(57L));
            order.verify(buckets).tryConfirmByUsers(17L, List.of(11L));
            when(templates.lockForConfirmation(17L)).thenReturn(17L);
            when(issues.confirm(17L, List.of(57L))).thenReturn(0);
            when(issues.entries(List.of(57L))).thenReturn(List.of(
                    new CouponIssue(57, 17, 11, null, "alpha", 1, "{}", "token", 0, true)));
            assertEquals(0, target.confirmIssues(17L, List.of(row)));
            verify(buckets, times(1)).tryConfirmByUsers(17L, List.of(11L));
            verify(buckets).lockForConfirmation(17L, List.of(11L));
            verify(transactions, times(3)).commit(any());
        } finally {
            meters.close();
        }
    }

    @Test
    void readAheadStillRechecksTheCommittedOrdinalAndRequestPair() {
        var store = enablePreflight();
        var buyers = List.of(11L, 12L);
        var requests = List.of(first, second);
        var old = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "old", 0, false);
        when(store.freshWallet(17L, buyers)).thenReturn(Optional.of(Map.of(12L, 1L)));
        when(store.quota(17L, buyers)).thenReturn(List.of(new BatchQuota(null, null, 1L), new BatchQuota(11L, 1L, null)));
        when(store.find(17L, List.of(new RequestKey(11L, "alpha")))).thenReturn(List.of(old));
        when(store.insert(anyList())).thenReturn(1);
        var meters = new SimpleMeterRegistry();
        try (var reader = new CouponAdmissionReadAhead(ledger, meters)) {
            var pending = reader.plan(17L, requests);
            pending.submit();
            await().atMost(Duration.ofSeconds(5)).until(pending::finished);
            verifyNoInteractions(templates, holds);
            var reply = ledger.acceptBatch(17L, requests, pending);
            assertSame(old, reply.get(0).result().issue());
            assertFalse(reply.get(0).result().created());
            assertEquals(2L, reply.get(1).result().issue().userOrdinal());
            verify(store, times(1)).freshWallet(17L, buyers);
            verify(store).quota(17L, buyers);
            verify(templates).findForPublish(17L);
            assertEquals(2, meters.get("mall.coupon.issue.ahead").tag("outcome", "used").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void aCommitBetweenNegativePreflightAndLockReturnsTheConcurrentReceipt() {
        var store = enablePreflight();
        var buyers = List.of(11L, 12L);
        var key = new RequestKey(11L, "alpha");
        var old = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "other", 0, false);
        when(store.freshWallet(17L, buyers)).thenReturn(Optional.of(Map.of(12L, 1L)));
        when(store.quota(17L, buyers)).thenReturn(List.of(new BatchQuota(null, null, 1L), new BatchQuota(11L, 1L, null)));
        when(store.find(17L, List.of(key))).thenReturn(List.of(old));
        when(store.insert(anyList())).thenReturn(1);
        var results = ledger.acceptBatch(17L, List.of(first, second, duplicate));
        assertSame(old, results.get(0).result().issue());
        assertSame(old, results.get(2).result().issue());
        assertFalse(results.get(0).result().created());
        assertEquals(2L, results.get(1).result().issue().userOrdinal());
        var order = inOrder(store, templates);
        order.verify(store).freshWallet(17L, buyers);
        order.verify(templates).findForPublish(17L);
        order.verify(store).quota(17L, buyers);
        order.verify(store).find(17L, List.of(key));
        order.verify(store).insert(anyList());
        verify(store, times(1)).find(eq(17L), anyList());
        verifyNoInteractions(wallet);
    }

    @Test
    void missingSummaryUsesOriginalChecksAndCorruptRowsStopBeforeTheLock() {
        var store = enablePreflight();
        var buyers = List.of(11L, 12L);
        var old = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "other", 0, false);
        when(store.freshWallet(17L, buyers)).thenThrow(new DataIntegrityViolationException("unexpected buyer"))
                .thenThrow(new DataAccessResourceFailureException("unavailable")).thenReturn(Optional.empty());
        when(store.find(17L, List.of(new RequestKey(11L, "alpha"), new RequestKey(12L, "alpha")))).thenReturn(List.of(old));
        when(store.quota(17L, List.of(12L))).thenReturn(List.of(new BatchQuota(null, null, 1L)));
        when(wallet.counts(17L, List.of(12L))).thenReturn(Map.of(12L, 2L));
        assertThrows(DataIntegrityViolationException.class, () -> ledger.acceptBatch(17L, List.of(first, second)));
        verifyNoInteractions(templates, holds);
        for (int attempt = 0; attempt < 2; attempt++) {
            var results = ledger.acceptBatch(17L, List.of(first, second));
            assertSame(old, results.get(0).result().issue());
            assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), assertThrows(BizException.class, results.get(1)::result).getCode());
        }
        verify(store, times(2)).find(eq(17L), anyList());
        verify(wallet, times(2)).counts(17L, List.of(12L));
        verify(store, never()).insert(anyList());
    }

    @Test
    void preflightIsNeverUsedAcrossDataSourcesOrWhenRouted() {
        var store = enablePreflight();
        var buyers = List.of(11L, 12L);
        when(store.quota(17L, buyers)).thenReturn(List.of(new BatchQuota(null, null, 3L)));
        when(store.sharesWallet(wallet)).thenReturn(false);
        ledger.acceptBatch(17L, List.of(first, second));
        when(store.sharesWallet(wallet)).thenReturn(true);
        var sharded = new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true")
                .withProperty("mall.coupon.issue.sharding-batch-quota-read", "true")
                .withProperty("mall.coupon.issue.combined-preflight", "true");
        sharded.setActiveProfiles("sharding");
        ledger.configureBatchQuota(sharded, new SimpleMeterRegistry());
        ledger.acceptBatch(17L, List.of(first, second));
        verify(store, never()).freshWallet(eq(17L), anyList());
        verify(wallet, times(2)).counts(17L, buyers);
        verify(store, times(2)).find(eq(17L), anyList());
    }

    @Test
    void freshQuotaReadPreservesBuyerOrderAndWalletFloorWithOneLockedRead() {
        var registry = new SimpleMeterRegistry();
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true"), registry);
        var buyers = List.of(11L, 12L);
        when(wallet.counts(17L, buyers)).thenReturn(Map.of(11L, 1L));
        when(issues.batchQuota(17L, buyers)).thenReturn(List.of(new BatchQuota(null, null, 1L)));
        var rows = ledger.acceptBatch(17L, List.of(first, second, duplicate));
        assertEquals(2, rows.get(0).result().issue().userOrdinal());
        assertEquals(1, rows.get(1).result().issue().userOrdinal());
        assertSame(rows.get(0).result().issue(), rows.get(2).result().issue());
        assertFalse(rows.get(2).result().created());
        var order = inOrder(issues, wallet, templates, holds);
        order.verify(issues).requests(eq(17L), anyList());
        order.verify(wallet).counts(17L, buyers);
        order.verify(templates).findForPublish(17L);
        order.verify(issues).batchQuota(17L, buyers);
        order.verify(issues).insert(anyList());
        order.verify(holds).reserveBatch(anyList(), eq(2), eq(2L));
        verify(issues, times(1)).requests(eq(17L), anyList());
        verify(issues, never()).positions(eq(17L), anyList());
        verify(issues, never()).pending(17L);
        assertEquals(1, registry.get("mall.checkout.optimization.hits").tag("path", "batch_quota_read").counter().count());
    }

    @Test
    void preparedSummaryChecksOnlyHistoricalBuyersAndPreservesMultipleKeysForOneOwner() {
        var registry = new SimpleMeterRegistry();
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true"), registry);
        var next = new Request(11, "other", "next");
        var old = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "old", 0, false);
        var fresh = new RequestKey(12, "alpha");
        var prior = new RequestKey(11, "alpha");
        var newKey = new RequestKey(11, "other");
        when(store.quota(17L, List.of(11L, 12L))).thenReturn(List.of(
                new BatchQuota(null, null, 1L), new BatchQuota(11L, 1L, null)));
        when(store.find(17L, List.of(prior, newKey))).thenReturn(List.of(old));
        when(store.insert(anyList())).thenReturn(2);
        var rows = ledger.acceptBatch(17, List.of(first, second, next, duplicate));
        assertSame(old, rows.get(0).result().issue());
        assertSame(old, rows.get(3).result().issue());
        assertEquals(1L, rows.get(1).result().issue().userOrdinal());
        assertEquals(2L, rows.get(2).result().issue().userOrdinal());
        var order = inOrder(store, templates);
        order.verify(store).find(17, List.of(prior, fresh, newKey));
        order.verify(templates).findForPublish(17L);
        order.verify(store).quota(17, List.of(11L, 12L));
        order.verify(store).find(17, List.of(prior, newKey));
        order.verify(store).insert(anyList());
        verify(issues, never()).requests(eq(17L), anyList());
        verify(issues, never()).batchQuota(eq(17L), anyList());
        registry.close();
    }

    @Test
    void concurrentOriginalReceiptWinsEvenWhenSoldOutInCombinedRead() {
        var registry = new SimpleMeterRegistry();
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true"), registry);
        var stored = new CouponIssue(90, 17, 11, null, "alpha", 1, "{}", "old", 0, true);
        var keys = List.of(new RequestKey(11, "alpha"), new RequestKey(12, "alpha"));
        when(issues.requests(17L, keys)).thenReturn(List.of());
        when(issues.requests(17L, List.of(keys.get(0)))).thenReturn(List.of(stored));
        when(issues.batchQuota(17L, List.of(11L, 12L))).thenReturn(List.of(
                new BatchQuota(11L, 1L, null), new BatchQuota(null, null, 3L)));
        var rows = ledger.acceptBatch(17L, List.of(first, second));
        assertSame(stored, rows.get(0).result().issue());
        assertFalse(rows.get(0).result().created());
        assertEquals(ResultCode.COUPON_SOLD_OUT.getCode(), assertThrows(BizException.class, rows.get(1)::result).getCode());
        verify(issues).requests(17L, keys);
        verify(issues).requests(17L, List.of(keys.get(0)));
        verify(issues, never()).insert(anyList());
        verifyNoInteractions(holds);
    }

    @Test
    void combinedReadUsesIssuerOrdinalAndRejectsIncompleteOrUnownedQuotaRows() {
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true"),
                new SimpleMeterRegistry());
        var buyers = List.of(11L, 12L);
        var total = new BatchQuota(null, null, 1L);
        var full = new BatchQuota(11L, 2L, null);
        for (var broken : List.of(List.of(full), List.of(total, total), List.of(total, full, full),
                List.of(total, new BatchQuota(13L, 1L, null)), List.of(new BatchQuota(null, null, -1L)),
                List.of(total, new BatchQuota(12L, 0L, null)))) {
            when(issues.batchQuota(17L, buyers)).thenReturn(broken);
            assertThrows(DataIntegrityViolationException.class, () -> ledger.acceptBatch(17L, List.of(first, second)));
        }
        verify(issues, never()).insert(anyList());
        verifyNoInteractions(holds);
        when(issues.batchQuota(17L, buyers)).thenReturn(List.of(total, full));
        var rows = ledger.acceptBatch(17L, List.of(first, second));
        assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), assertThrows(BizException.class, rows.get(0)::result).getCode());
        assertEquals(1, rows.get(1).result().issue().userOrdinal());
    }

    @Test
    void shardedProfileCannotUseSingleDatabaseQuotaQuery() {
        var environment = new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read", "true");
        environment.setActiveProfiles("sharding");
        var registry = new SimpleMeterRegistry();
        ledger.configureBatchQuota(environment, registry);
        assertEquals(0, registry.get("mall.coupon.issue.batch_quota_read").gauge().value());
        assertTrue(ledger.acceptBatch(17L, List.of(first, second)).get(0).result().created());
        verify(issues, never()).batchQuota(eq(17L), anyList());
        verify(issues).pending(17L);
        verify(issues).positions(17L, List.of(11L, 12L));
    }

    @Test
    void appliesWalletAndLedgerFloorsBeforeUsingRemainingSlotsInRequestOrder() {
        var buyers = List.of(11L, 12L, 13L);
        when(wallet.counts(17, buyers)).thenReturn(Map.of(11L, 1L));
        when(issues.positions(17, buyers)).thenReturn(List.of(new Position(12, 1)));
        when(issues.pending(17)).thenReturn(1L);
        var results = ledger.acceptBatch(17, List.of(first, new Request(11, "Alpha", "other"), second,
                duplicate, new Request(13, "alpha", "late")));
        var a = results.get(0).acceptance();
        var b = results.get(2).acceptance();
        assertTrue(a.created());
        assertTrue(b.created());
        assertEquals(2L, a.issue().userOrdinal());
        assertEquals(2L, b.issue().userOrdinal());
        assertEquals("trace-first", a.issue().traceId());
        assertEquals("trace-second", b.issue().traceId());
        assertEquals("trace-first", snapshots.decode(a.issue()).getOriginTraceId());
        assertEquals("trace-second", snapshots.decode(b.issue()).getOriginTraceId());
        assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), assertThrows(BizException.class, results.get(1)::result).getCode());
        assertSame(a.issue(), results.get(3).acceptance().issue());
        assertFalse(results.get(3).acceptance().created());
        assertEquals(ResultCode.COUPON_SOLD_OUT.getCode(), assertThrows(BizException.class, results.get(4)::result).getCode());
        verify(templates).findForPublish(17);
        verify(wallet).counts(17, buyers);
        verify(issues).pending(17);
        verify(issues).positions(17, buyers);
        var order = inOrder(issues, holds, metrics);
        order.verify(issues).insert(List.of(a.issue(), b.issue()));
        order.verify(holds).reserveBatch(List.of(a.issue(), b.issue()), 2, 2L);
        order.verify(metrics).record("accepted", 2);
    }

    @Test
    void walletDatabaseReadsOverlapAndJoinBeforeTheTemplateLock() {
        var entered = new CountDownLatch(2);
        var completed = new AtomicInteger();
        doReturn((LongFunction<Long>) user -> user % 2).when(wallet).databases();
        when(wallet.counts(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> users = call.getArgument(1);
            assertEquals(1, users.size());
            entered.countDown();
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            completed.incrementAndGet();
            return Map.of(users.get(0), 1L);
        });
        when(templates.findForPublish(17L)).thenAnswer(call -> {
            assertEquals(2, completed.get());
            return template;
        });
        ledger.configureAdmissionReads(2);
        try {
            var results = ledger.acceptBatch(17, List.of(first, second));
            assertEquals(2, results.size());
            assertTrue(results.stream().allMatch(row -> row.result().issue().userOrdinal() == 2));
        } finally {
            ledger.closeAdmissionReads();
        }
    }

    @Test
    void failedWalletDatabaseCannotGrantWithoutAUserBaselineOrBlockAnotherDatabase() {
        doReturn((LongFunction<Long>) user -> user % 2).when(wallet).databases();
        var unavailable = new DataAccessResourceFailureException("offline");
        when(wallet.counts(17, List.of(11L, 13L))).thenThrow(unavailable);
        when(wallet.counts(17, List.of(12L))).thenReturn(Map.of(12L, 1L));
        ledger.configureAdmissionReads(2);
        List<CouponIssueLedger.Outcome> results;
        try {
            results = ledger.acceptBatch(17, List.of(first, second, duplicate, new Request(13, "Z", "last")));
        } finally {
            ledger.closeAdmissionReads();
        }
        assertSame(unavailable, results.get(0).failure());
        assertSame(unavailable, results.get(2).failure());
        assertSame(unavailable, results.get(3).failure());
        assertEquals(2L, results.get(1).result().issue().userOrdinal());
        verify(issues).positions(17, List.of(12L));
        verify(issues).insert(List.of(results.get(1).result().issue()));
        verify(metrics).record("admission_wallet_failed", 1);
    }

    @Test
    void alreadyAcceptedBatchSkipsWalletAndTransaction() {
        var row = new CouponIssue(50, 17, 11, null, "alpha", 1, "{}", "initial", 0, true);
        when(issues.requests(17, List.of(new RequestKey(11, "alpha")))).thenReturn(List.of(row));
        var results = ledger.acceptBatch(17, List.of(first, duplicate));
        assertEquals(2, results.size());
        results.forEach(result -> {
            assertFalse(result.acceptance().created());
            assertSame(row, result.acceptance().issue());
        });
        verifyNoInteractions(wallet, transactions, holds);
    }

    @Test
    void lockedReplayWinsOverExpirationAndOnlyMissingBuyersNeedWalletReads() {
        template.setStatus(CouponEnums.TEMPLATE_ENDED);
        var a = new CouponIssue(50, 17, 11, null, "alpha", 1, "{}", "initial", 0, true);
        var b = new CouponIssue(51, 17, 12, null, "alpha", 1, "{}", "concurrent", 0, false);
        var keys = List.of(new RequestKey(11, "alpha"), new RequestKey(12, "alpha"), new RequestKey(13, "beta"));
        when(issues.requests(17, keys)).thenReturn(List.of(a));
        when(issues.requests(17, keys.subList(1, 3))).thenReturn(List.of(b));
        var results = ledger.acceptBatch(17, List.of(first, second, new Request(13, "beta", "late")));
        assertSame(a, results.get(0).acceptance().issue());
        assertSame(b, results.get(1).acceptance().issue());
        assertFalse(results.get(1).acceptance().created());
        assertEquals(ResultCode.COUPON_ENDED.getCode(), assertThrows(BizException.class, results.get(2)::result).getCode());
        var order = inOrder(issues, wallet, templates);
        order.verify(issues).requests(17, keys);
        order.verify(wallet).counts(17, List.of(12L, 13L));
        order.verify(templates).findForPublish(17);
        order.verify(issues).requests(17, keys.subList(1, 3));
        verifyNoInteractions(holds);
    }

    @Test
    void splitRetryDiscardsTheFirstCombinedWalletRead() {
        var store = enablePreflight();
        var initial = List.of(11L, 12L, 13L);
        var rest = List.of(11L, 13L);
        when(store.freshWallet(17L, initial)).thenReturn(Optional.of(Map.of()));
        when(store.quota(eq(17L), anyList())).thenReturn(List.of(new BatchQuota(null, null, 0L)));
        when(store.insert(anyList())).thenAnswer(call -> call.<List<CouponIssue>>getArgument(0).size());
        when(wallet.counts(17L, rest)).thenReturn(Map.of(11L, 1L));
        var refusal = new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
        doAnswer(call -> {
            List<CouponIssue> batch = call.getArgument(0);
            throw new CouponIssueHolds.BatchRefusal(batch.get(1), refusal);
        }).doNothing().when(holds).reserveBatch(anyList(), eq(2), eq(3L));
        var result = ledger.acceptBatch(17L, List.of(first, second, new Request(13L, "other", "tail")));
        assertSame(refusal, result.get(1).failure());
        assertEquals(2L, result.get(0).result().issue().userOrdinal());
        assertEquals(1L, result.get(2).result().issue().userOrdinal());
        var order = inOrder(store, wallet);
        order.verify(store).freshWallet(17L, initial);
        order.verify(store).quota(17L, initial);
        order.verify(wallet).counts(17L, rest);
        order.verify(store).quota(17L, rest);
    }

    @Test
    void explicitRefusalRollsBackCandidatesAndRetriesOtherKeysWithTheirOwnTrace() {
        var refusal = new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
        doAnswer(call -> {
            List<CouponIssue> batch = call.getArgument(0);
            throw new CouponIssueHolds.BatchRefusal(batch.get(1), refusal);
        }).doNothing().when(holds).reserveBatch(anyList(), eq(2), eq(3L));
        var results = ledger.acceptBatch(17, List.of(first, second, new Request(12, "beta", "retry"),
                new Request(13, "gamma", "tail"), second));
        assertEquals(104L, results.get(0).result().issue().claimId());
        assertEquals("trace-first", results.get(0).result().issue().traceId());
        assertSame(refusal, results.get(1).failure());
        assertSame(refusal, results.get(4).failure());
        var replacement = results.get(2).acceptance().issue();
        assertEquals(1L, replacement.userOrdinal());
        assertEquals(105L, replacement.claimId());
        assertEquals("retry", replacement.traceId());
        var tail = results.get(3).acceptance().issue();
        assertEquals(106L, tail.claimId());
        verify(holds).reserveBatch(List.of(results.get(0).acceptance().issue(), replacement, tail), 2, 3);
        verify(transactions, times(2)).commit(any());
        verify(metrics).record("admission_split", 1);
        verify(metrics).record("accepted", 3);
        verify(issues, never()).request(17, 12, "alpha");
    }

    @Test
    void secondExplicitRefusalEndsBatchRetriesAndPreservesBothRefusals() {
        var refusal = new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
        doAnswer(call -> {
            List<CouponIssue> batch = call.getArgument(0);
            throw new CouponIssueHolds.BatchRefusal(batch.get(0), refusal);
        }).when(holds).reserveBatch(anyList(), eq(2), eq(3L));
        when(issues.quota(17, 13, "gamma")).thenReturn(new CouponIssueMapper.Quota(0, 0, null));
        when(issues.quota(17, 14, "delta")).thenReturn(new CouponIssueMapper.Quota(1, 0, null));
        var rows = ledger.acceptBatch(17, List.of(first, second, new Request(13, "gamma", "third"),
                new Request(14, "delta", "fourth")));
        assertSame(refusal, rows.get(0).failure());
        assertSame(refusal, rows.get(1).failure());
        assertTrue(rows.get(2).result().created());
        assertTrue(rows.get(3).result().created());
        verify(holds, times(2)).reserveBatch(anyList(), eq(2), eq(3L));
        verify(transactions, times(4)).commit(any());
    }

    @Test
    void ambiguousSecondBatchCannotFallBackToAdditionalReservations() {
        var refusal = new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
        var unknown = new TransactionSystemException("unknown commit");
        doAnswer(call -> {
            List<CouponIssue> batch = call.getArgument(0);
            throw new CouponIssueHolds.BatchRefusal(batch.get(0), refusal);
        }).doThrow(unknown).when(holds).reserveBatch(anyList(), eq(2), eq(3L));
        var rows = ledger.acceptBatch(17, List.of(first, second, new Request(13, "gamma", "third")));
        assertSame(refusal, rows.get(0).failure());
        assertSame(unknown, rows.get(1).failure());
        assertSame(unknown, rows.get(2).failure());
        verify(transactions, times(2)).commit(any());
        verify(issues, never()).quota(eq(17L), org.mockito.ArgumentMatchers.anyLong(), any());
    }

    @Test
    void shortInsertNeverTouchesRedis() {
        when(issues.insert(anyList())).thenReturn(1);
        assertThrows(DataIntegrityViolationException.class, () -> ledger.acceptBatch(17, List.of(first, second)));
        verifyNoInteractions(holds);
    }

    @Test
    void resolvedReceiptSurvivesAnUnknownCommitForNewRequests() {
        var row = new CouponIssue(50, 17, 11, null, "alpha", 1, "{}", "original", 0, true);
        when(issues.requests(17, List.of(new RequestKey(11, "alpha"), new RequestKey(12, "alpha")))).thenReturn(List.of(row));
        var failure = new TransactionSystemException("lost acknowledgement");
        doAnswer(call -> {
            call.<Supplier<?>>getArgument(0).get();
            throw failure;
        }).when(transactions).commit(any());
        var results = ledger.acceptBatch(17, List.of(first, second, duplicate));
        assertSame(row, results.get(0).result().issue());
        assertSame(failure, assertThrows(TransactionSystemException.class, results.get(1)::result));
        assertFalse(results.get(2).result().created());
        verify(transactions).commit(any());
        verify(metrics, never()).record(eq("accepted"), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void ambiguousRedisFailureIsNeverConvertedToPerRequestRejection() {
        var failure = new BizException(ResultCode.SYSTEM_ERROR);
        doThrow(failure).when(holds).reserveBatch(anyList(), eq(2), eq(3L));
        assertSame(failure, assertThrows(BizException.class, () -> ledger.acceptBatch(17, List.of(first, second))));
        verify(transactions).commit(any());
        verify(metrics, never()).record(eq("admission_split"), org.mockito.ArgumentMatchers.anyInt());
        verify(metrics, never()).record(eq("accepted"), org.mockito.ArgumentMatchers.anyInt());
    }

    private static void awaitConfirmations(CouponIssueLedger target, int expected) {
        await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(2))
                .until(() -> target.queuedConfirmations(17L) == expected);
    }

    @Test
    void concurrentConfirmCallsForSameTemplateCoalesceIntoOneLockAndCommit() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(templates.lockForConfirmation(17L)).thenReturn(17L);
        when(issues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> ids = call.getArgument(1);
            if (ids.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, java.util.concurrent.TimeUnit.SECONDS));
            }
            return ids.size();
        });
        when(templates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenReturn(1);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> ledger.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var f2 = pool.submit(() -> ledger.confirm(17L, List.of(2L, 3L)));
            awaitConfirmations(ledger, 1);
            var f3 = pool.submit(() -> ledger.confirm(17L, List.of(4L)));
            awaitConfirmations(ledger, 2);
            release.countDown();
            assertEquals(1, f1.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(2, f2.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(1, f3.get(5, java.util.concurrent.TimeUnit.SECONDS));
            verify(templates, times(2)).lockForConfirmation(17L);
            verify(issues).confirm(17L, List.of(2L, 3L, 4L));
            assertEquals(0, ledger.queuedConfirmations(17L));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void acceptAndConfirmShareTemplateTurnWithoutOverlappingRowLock() throws Exception {
        var inTransaction = new java.util.concurrent.atomic.AtomicInteger();
        var overlapped = new java.util.concurrent.atomic.AtomicBoolean();
        var acceptEntered = new java.util.concurrent.CountDownLatch(1);
        var releaseAccept = new java.util.concurrent.CountDownLatch(1);
        when(templates.findForPublish(17L)).thenAnswer(call -> {
            if (inTransaction.incrementAndGet() > 1) {
                overlapped.set(true);
            }
            acceptEntered.countDown();
            assertTrue(releaseAccept.await(5, java.util.concurrent.TimeUnit.SECONDS));
            inTransaction.decrementAndGet();
            return template;
        });
        when(templates.lockForConfirmation(17L)).thenAnswer(call -> {
            if (inTransaction.incrementAndGet() > 1) {
                overlapped.set(true);
            }
            inTransaction.decrementAndGet();
            return 17L;
        });
        when(issues.confirm(eq(17L), anyList())).thenAnswer(call -> ((List<?>) call.getArgument(1)).size());
        when(templates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenReturn(1);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            var acceptFuture = pool.submit(() -> ledger.acceptBatch(17, List.of(first, second)));
            assertTrue(acceptEntered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var c1 = pool.submit(() -> ledger.confirm(17L, List.of(10L)));
            awaitConfirmations(ledger, 1);
            var c2 = pool.submit(() -> ledger.confirm(17L, List.of(20L, 30L)));
            awaitConfirmations(ledger, 2);
            releaseAccept.countDown();
            assertEquals(2, acceptFuture.get(5, java.util.concurrent.TimeUnit.SECONDS).size());
            assertEquals(1, c1.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(2, c2.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertFalse(overlapped.get());
            verify(templates, times(1)).lockForConfirmation(17L);
            verify(issues).confirm(17L, List.of(10L, 20L, 30L));
            assertEquals(0, ledger.queuedConfirmations(17L));
        } finally {
            releaseAccept.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void unknownCommitPropagatesWithoutRetryOrAcceptanceMetrics() {
        var failure = new TransactionSystemException("unknown commit");
        doAnswer(call -> {
            call.<Supplier<?>>getArgument(0).get();
            throw failure;
        }).when(transactions).commit(any());
        assertSame(failure, assertThrows(TransactionSystemException.class, () -> ledger.acceptBatch(17, List.of(first, second))));
        verify(transactions).commit(any());
        verify(issues).insert(anyList());
        verify(metrics, never()).record(eq("accepted"), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void coalescedConfirmNeverSwallowsErrorOrUnknownCommitOrInfrastructureOutage() throws Exception {
        for (Throwable fault : List.of(
                new TransactionSystemException("commit ack lost"),
                new DataAccessResourceFailureException("db down"),
                new AssertionError("fatal jvm error"))) {
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            var localTemplates = mock(CouponTemplateMapper.class);
            var localIssues = mock(CouponIssueMapper.class);
            var localTx = mock(CouponIssueTransactions.class);
            var localLedger = new CouponIssueLedger(localTemplates, localIssues, wallet, holds, snapshots,
                    localTx, ids, metrics, mock());
            when(localTemplates.lockForConfirmation(17L)).thenReturn(17L);
            when(localTx.commit(any())).thenAnswer(call -> {
                var result = call.<Supplier<?>>getArgument(0).get();
                return result;
            });
            when(localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
                List<Long> idsArg = call.getArgument(1);
                if (idsArg.equals(List.of(1L))) {
                    entered.countDown();
                    assertTrue(release.await(5, java.util.concurrent.TimeUnit.SECONDS));
                    return 1;
                }
                if (fault instanceof Error err) {
                    throw err;
                }
                throw (RuntimeException) fault;
            });
            when(localTemplates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenReturn(1);
            var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
            try {
                var firstCall = pool.submit(() -> localLedger.confirm(17L, List.of(1L)));
                assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
                var secondCall = pool.submit(() -> localLedger.confirm(17L, List.of(2L)));
                awaitConfirmations(localLedger, 1);
                var thirdCall = pool.submit(() -> localLedger.confirm(17L, List.of(3L)));
                awaitConfirmations(localLedger, 2);
                release.countDown();
                assertEquals(1, firstCall.get(5, java.util.concurrent.TimeUnit.SECONDS));
                var ex2 = assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> secondCall.get(5, java.util.concurrent.TimeUnit.SECONDS));
                var ex3 = assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> thirdCall.get(5, java.util.concurrent.TimeUnit.SECONDS));
                assertSame(fault, ex2.getCause());
                assertSame(fault, ex3.getCause());
                verify(localTemplates, times(2)).lockForConfirmation(17L);
                assertEquals(0, localLedger.queuedConfirmations(17L));
            } finally {
                release.countDown();
                pool.shutdownNow();
            }
        }
    }

    @Test
    void clockRollbackDefersWholeTicketWithoutCreditingThePartialUpdate() {
        var ids = List.of(5L, 6L);
        when(templates.lockForConfirmation(17L)).thenReturn(17L);
        when(issues.confirm(17L, ids)).thenReturn(1, 2, 0);
        var firstRow = new CouponIssue(5L, 17L, 11L, null, "k1", 1L, "{}", "t1", 0, true);
        var pending = new CouponIssue(6L, 17L, 12L, null, "k2", 1L, "{}", "t2", 0, false);
        var delivered = new CouponIssue(6L, 17L, 12L, null, "k2", 1L, "{}", "t2", 0, true);
        when(issues.entries(ids)).thenReturn(List.of(firstRow, pending)).thenReturn(List.of(firstRow, delivered));
        when(templates.incrReceivedBy(17L, 2)).thenReturn(1);
        assertThrows(org.springframework.dao.TransientDataAccessResourceException.class, () -> ledger.confirm(17L, ids));
        verify(metrics).record("confirmation_clock_deferred", 1);
        verify(templates, never()).incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt());
        assertEquals(2, ledger.confirm(17L, ids));
        assertEquals(0, ledger.confirm(17L, ids));
        verify(templates).incrReceivedBy(17L, 2);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void coalescedConfirmRetriesOriginalTicketsOnPartialConflictOrClockDeferral(boolean clockRegression) throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(templates.lockForConfirmation(17L)).thenReturn(17L);
        when(issues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idsArg = call.getArgument(1);
            if (idsArg.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, java.util.concurrent.TimeUnit.SECONDS));
                return 1;
            }
            if (idsArg.size() == 2) {
                return 1;
            }
            return idsArg.equals(List.of(2L)) ? 0 : 1;
        });
        var deliveredTwo = new CouponIssue(2L, 17L, 11L, null, "k2", 1L, "{}", "t2", 0, true);
        var pendingThree = new CouponIssue(3L, 17L, 12L, null, "k3", 1L, "{}", "t3", 0, false);
        when(issues.entries(anyList())).thenAnswer(call -> {
            List<Long> ids = call.getArgument(0);
            if (ids.size() == 2) {
                return clockRegression ? List.of(deliveredTwo, pendingThree) : List.of();
            }
            return List.of(deliveredTwo);
        });
        when(templates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenReturn(1);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> ledger.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            var f2 = pool.submit(() -> ledger.confirm(17L, List.of(2L)));
            awaitConfirmations(ledger, 1);
            var f3 = pool.submit(() -> ledger.confirm(17L, List.of(3L)));
            awaitConfirmations(ledger, 2);
            release.countDown();
            assertEquals(1, f1.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0, f2.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(1, f3.get(5, java.util.concurrent.TimeUnit.SECONDS));
            verify(metrics, times(clockRegression ? 1 : 0)).record("confirmation_clock_deferred", 1);
            verify(templates, times(4)).lockForConfirmation(17L);
            verify(templates, times(2)).incrReceivedBy(17L, 1);
            assertEquals(0, ledger.queuedConfirmations(17L));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private final class ConfirmTxFixture {
        private final CouponTemplateMapper localTemplates = mock();
        private final CouponIssueMapper localIssues = mock();
        private final CouponIssueTransactions localTx = mock();
        private final CouponIssueMetrics localMetrics = mock();
        private final CouponIssueLedger target;
        private final Map<Long, CouponIssue> rows = new HashMap<>();
        private final Set<Long> futureAccepted = new HashSet<>();
        private boolean templateExists = true;
        private int total;
        private int received;
        private final AtomicBoolean rollbackSawCleanState = new AtomicBoolean(true);
        private final AtomicInteger expectedReceivedOnFallback = new AtomicInteger(-1);
        private final AtomicInteger expectedDeliveredOnFallback = new AtomicInteger(-1);

        private ConfirmTxFixture(int total, int received, boolean optimistic) {
            this.total = total;
            this.received = received;
            this.target = new CouponIssueLedger(localTemplates, localIssues, wallet, holds, snapshots,
                    localTx, ids, localMetrics, mock(), optimistic);
            when(localTx.commit(any())).thenAnswer(call -> {
                int savedReceived = this.received;
                var savedRows = new HashMap<>(this.rows);
                try {
                    return call.<Supplier<?>>getArgument(0).get();
                } catch (Throwable failure) {
                    this.received = savedReceived;
                    this.rows.clear();
                    this.rows.putAll(savedRows);
                    throw failure;
                }
            });
            when(localTemplates.lockForConfirmation(17L)).thenAnswer(call -> {
                if (expectedReceivedOnFallback.get() >= 0 && this.received != expectedReceivedOnFallback.get()) {
                    rollbackSawCleanState.set(false);
                }
                if (expectedDeliveredOnFallback.get() >= 0 && deliveredCount() != expectedDeliveredOnFallback.get()) {
                    rollbackSawCleanState.set(false);
                }
                return templateExists ? 17L : null;
            });
            when(localTemplates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenAnswer(call -> {
                int delta = call.getArgument(1);
                if (!templateExists || this.received + delta > this.total) {
                    return 0;
                }
                this.received += delta;
                return 1;
            });
            when(localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
                List<Long> idList = call.getArgument(1);
                int updated = 0;
                for (var id : new LinkedHashSet<>(idList)) {
                    var row = this.rows.get(id);
                    if (row != null && row.templateId() == 17L && !row.delivered() && !futureAccepted.contains(id)) {
                        this.rows.put(id, withDelivered(row, true));
                        updated++;
                    }
                }
                return updated;
            });
            when(localIssues.entries(anyList())).thenAnswer(call -> {
                List<Long> idList = call.getArgument(0);
                return new LinkedHashSet<>(idList).stream().filter(this.rows::containsKey).map(this.rows::get).toList();
            });
        }

        private void addRow(long claimId, long templateId, boolean delivered, boolean future) {
            rows.put(claimId, new CouponIssue(claimId, templateId, 100L + claimId, null, "k" + claimId, 1L, "{}",
                    "t" + claimId, 0, delivered));
            if (future) {
                futureAccepted.add(claimId);
            }
        }

        private void expectCleanStateBeforeFallback(int expectedReceived, int expectedDelivered) {
            expectedReceivedOnFallback.set(expectedReceived);
            expectedDeliveredOnFallback.set(expectedDelivered);
        }

        private int deliveredCount() {
            return (int) rows.values().stream().filter(CouponIssue::delivered).count();
        }
    }

    private static CouponIssue withDelivered(CouponIssue row, boolean delivered) {
        return new CouponIssue(row.claimId(), row.templateId(), row.userId(), row.merchantId(), row.requestKey(),
                row.userOrdinal(), row.payload(), row.traceId(), row.attempts(), delivered);
    }

    @Test
    void defaultLedgerKeepsLegacyThreeStatementConfirmationOrder() {
        var fixture = new ConfirmTxFixture(4, 0, false);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, false, false);
        assertEquals(2, fixture.target.confirm(17L, List.of(1L, 2L)));
        var order = inOrder(fixture.localTemplates, fixture.localIssues);
        order.verify(fixture.localTemplates).lockForConfirmation(17L);
        order.verify(fixture.localIssues).confirm(17L, List.of(1L, 2L));
        order.verify(fixture.localTemplates).incrReceivedBy(17L, 2);
        verify(fixture.localTx, times(1)).commit(any());
        verify(fixture.localIssues, never()).entries(anyList());
        assertEquals(2, fixture.received);
    }

    @Test
    void optimisticConfirmUsesTwoStatementsWithTemplateLockedFirst() {
        var fixture = new ConfirmTxFixture(4, 0, true);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, false, false);
        assertEquals(2, fixture.target.confirm(17L, List.of(1L, 2L)));
        var order = inOrder(fixture.localTemplates, fixture.localIssues);
        order.verify(fixture.localTemplates).incrReceivedBy(17L, 2);
        order.verify(fixture.localIssues).confirm(17L, List.of(1L, 2L));
        verify(fixture.localTemplates, never()).lockForConfirmation(17L);
        verify(fixture.localIssues, never()).entries(anyList());
        verify(fixture.localTx, times(1)).commit(any());
        assertEquals(2, fixture.received);
        assertEquals(2, fixture.deliveredCount());
    }

    @Test
    void optimisticConfirmSkipsFastPathWhenSingleBatchContainsDuplicateIds() {
        var fixture = new ConfirmTxFixture(4, 0, true);
        fixture.addRow(1L, 17L, false, false);
        var failure = assertThrows(DataIntegrityViolationException.class,
                () -> fixture.target.confirm(17L, List.of(1L, 1L)));
        assertEquals("Incomplete issuance confirmation", failure.getMessage());
        var order = inOrder(fixture.localTemplates, fixture.localIssues);
        order.verify(fixture.localTemplates).lockForConfirmation(17L);
        order.verify(fixture.localIssues).confirm(17L, List.of(1L, 1L));
        order.verify(fixture.localIssues).entries(List.of(1L, 1L));
        verify(fixture.localTemplates, never()).incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt());
        verify(fixture.localTx, times(1)).commit(any());
        assertEquals(0, fixture.received);
        assertEquals(0, fixture.deliveredCount());
    }

    @Test
    void optimisticSingleRollsBackBeforeLegacyFallbackOnAlreadyConfirmedAndPartialHit() {
        var alreadyDone = new ConfirmTxFixture(5, 1, true);
        alreadyDone.addRow(1L, 17L, true, false);
        alreadyDone.expectCleanStateBeforeFallback(1, 1);
        assertEquals(0, alreadyDone.target.confirm(17L, List.of(1L)));
        assertTrue(alreadyDone.rollbackSawCleanState.get());
        assertEquals(1, alreadyDone.received);
        verify(alreadyDone.localTx, times(2)).commit(any());

        var partial = new ConfirmTxFixture(5, 1, true);
        partial.addRow(1L, 17L, true, false);
        partial.addRow(2L, 17L, false, false);
        partial.expectCleanStateBeforeFallback(1, 1);
        assertEquals(1, partial.target.confirm(17L, List.of(1L, 2L)));
        assertTrue(partial.rollbackSawCleanState.get());
        assertEquals(2, partial.received);
        assertEquals(2, partial.deliveredCount());
        verify(partial.localTx, times(2)).commit(any());
        verify(partial.localTemplates, times(1)).lockForConfirmation(17L);
    }

    @Test
    void optimisticSingleRollsBackOnClockDeferralCapacityExceededMissingTemplateAndMissingRow() {
        var clock = new ConfirmTxFixture(5, 0, true);
        clock.addRow(1L, 17L, false, false);
        clock.addRow(2L, 17L, false, true);
        clock.expectCleanStateBeforeFallback(0, 0);
        assertThrows(TransientDataAccessResourceException.class, () -> clock.target.confirm(17L, List.of(1L, 2L)));
        assertTrue(clock.rollbackSawCleanState.get());
        assertEquals(0, clock.received);
        assertEquals(0, clock.deliveredCount());
        verify(clock.localMetrics).record("confirmation_clock_deferred", 1);
        verify(clock.localTx, times(2)).commit(any());

        var capacity = new ConfirmTxFixture(1, 0, true);
        capacity.addRow(1L, 17L, false, false);
        capacity.addRow(2L, 17L, false, false);
        capacity.expectCleanStateBeforeFallback(0, 0);
        assertThrows(DataIntegrityViolationException.class, () -> capacity.target.confirm(17L, List.of(1L, 2L)));
        assertTrue(capacity.rollbackSawCleanState.get());
        assertEquals(0, capacity.received);
        assertEquals(0, capacity.deliveredCount());
        verify(capacity.localTx, times(2)).commit(any());

        var missingTemplate = new ConfirmTxFixture(5, 0, true);
        missingTemplate.templateExists = false;
        missingTemplate.addRow(1L, 17L, false, false);
        var missingEx = assertThrows(BizException.class, () -> missingTemplate.target.confirm(17L, List.of(1L)));
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(), missingEx.getCode());
        verify(missingTemplate.localTx, times(2)).commit(any());

        var missingRow = new ConfirmTxFixture(5, 0, true);
        missingRow.addRow(1L, 17L, false, false);
        missingRow.expectCleanStateBeforeFallback(0, 0);
        assertThrows(DataIntegrityViolationException.class, () -> missingRow.target.confirm(17L, List.of(1L, 99L)));
        assertTrue(missingRow.rollbackSawCleanState.get());
        assertEquals(0, missingRow.received);
        assertEquals(0, missingRow.deliveredCount());
        verify(missingRow.localTx, times(2)).commit(any());
    }

    @Test
    void optimisticMergedConfirmCoalescesInTwoStatementsWithoutTemplateSelectForUpdate() throws Exception {
        var fixture = new ConfirmTxFixture(10, 0, true);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, false, false);
        fixture.addRow(3L, 17L, false, false);
        fixture.addRow(4L, 17L, false, false);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(fixture.localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idList = call.getArgument(1);
            if (idList.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            for (var id : idList) {
                fixture.rows.put(id, withDelivered(fixture.rows.get(id), true));
            }
            return idList.size();
        });
        var pool = Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> fixture.target.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var f2 = pool.submit(() -> fixture.target.confirm(17L, List.of(2L, 3L)));
            awaitConfirmations(fixture.target, 1);
            var f3 = pool.submit(() -> fixture.target.confirm(17L, List.of(4L)));
            awaitConfirmations(fixture.target, 2);
            release.countDown();
            assertEquals(1, f1.get(5, TimeUnit.SECONDS));
            assertEquals(2, f2.get(5, TimeUnit.SECONDS));
            assertEquals(1, f3.get(5, TimeUnit.SECONDS));
            verify(fixture.localTemplates, never()).lockForConfirmation(17L);
            var order = inOrder(fixture.localTemplates, fixture.localIssues);
            order.verify(fixture.localTemplates).incrReceivedBy(17L, 3);
            order.verify(fixture.localIssues).confirm(17L, List.of(2L, 3L, 4L));
            verify(fixture.localTx, times(2)).commit(any());
            assertEquals(4, fixture.received);
            assertEquals(0, fixture.target.queuedConfirmations(17L));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticMergedFallbackSplitsDirectlyToLegacyTicketsWithoutRetryAmplification() throws Exception {
        var fixture = new ConfirmTxFixture(10, 1, true);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, true, false);
        fixture.addRow(3L, 17L, false, false);
        fixture.addRow(4L, 17L, false, true);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(fixture.localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idList = call.getArgument(1);
            if (idList.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            int updated = 0;
            for (var id : new LinkedHashSet<>(idList)) {
                var row = fixture.rows.get(id);
                if (row != null && !row.delivered() && !fixture.futureAccepted.contains(id)) {
                    fixture.rows.put(id, withDelivered(row, true));
                    updated++;
                }
            }
            return updated;
        });
        var pool = Executors.newFixedThreadPool(4);
        try {
            var f1 = pool.submit(() -> fixture.target.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var f2 = pool.submit(() -> fixture.target.confirm(17L, List.of(2L)));
            awaitConfirmations(fixture.target, 1);
            var f3 = pool.submit(() -> fixture.target.confirm(17L, List.of(3L)));
            awaitConfirmations(fixture.target, 2);
            var f4 = pool.submit(() -> fixture.target.confirm(17L, List.of(4L)));
            awaitConfirmations(fixture.target, 3);
            release.countDown();
            assertEquals(1, f1.get(5, TimeUnit.SECONDS));
            assertEquals(0, f2.get(5, TimeUnit.SECONDS));
            assertEquals(1, f3.get(5, TimeUnit.SECONDS));
            var deferred = assertThrows(ExecutionException.class, () -> f4.get(5, TimeUnit.SECONDS));
            assertTrue(deferred.getCause() instanceof TransientDataAccessResourceException);
            verify(fixture.localTemplates, times(3)).lockForConfirmation(17L);
            verify(fixture.localTemplates, times(1)).incrReceivedBy(17L, 3);
            verify(fixture.localMetrics, times(1)).record("confirmation_clock_deferred", 1);
            verify(fixture.localTx, times(5)).commit(any());
            assertEquals(3, fixture.received);
            assertFalse(fixture.rows.get(4L).delivered());
            assertEquals(0, fixture.target.queuedConfirmations(17L));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticMergedCapacityExhaustionStillAllowsOneTicketToSucceedOnSplit() throws Exception {
        var fixture = new ConfirmTxFixture(2, 0, true);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, false, false);
        fixture.addRow(3L, 17L, false, false);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(fixture.localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idList = call.getArgument(1);
            if (idList.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            for (var id : idList) {
                fixture.rows.put(id, withDelivered(fixture.rows.get(id), true));
            }
            return idList.size();
        });
        var pool = Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> fixture.target.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var f2 = pool.submit(() -> fixture.target.confirm(17L, List.of(2L)));
            awaitConfirmations(fixture.target, 1);
            var f3 = pool.submit(() -> fixture.target.confirm(17L, List.of(3L)));
            awaitConfirmations(fixture.target, 2);
            release.countDown();
            assertEquals(1, f1.get(5, TimeUnit.SECONDS));
            int succeeded = 0;
            int rejected = 0;
            for (var future : List.of(f2, f3)) {
                try {
                    succeeded += future.get(5, TimeUnit.SECONDS);
                } catch (ExecutionException ex) {
                    assertTrue(ex.getCause() instanceof DataIntegrityViolationException);
                    rejected++;
                }
            }
            assertEquals(1, succeeded);
            assertEquals(1, rejected);
            assertEquals(2, fixture.received);
            assertEquals(2, fixture.deliveredCount());
            verify(fixture.localTemplates, times(2)).lockForConfirmation(17L);
            verify(fixture.localTx, times(4)).commit(any());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticMergedDuplicateIdsSkipOptimisticFallbackForOverlappingTickets() throws Exception {
        var fixture = new ConfirmTxFixture(5, 0, true);
        fixture.addRow(1L, 17L, false, false);
        fixture.addRow(2L, 17L, false, false);
        fixture.addRow(3L, 17L, false, false);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(fixture.localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idList = call.getArgument(1);
            if (idList.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            int updated = 0;
            for (var id : new LinkedHashSet<>(idList)) {
                var row = fixture.rows.get(id);
                if (row != null && !row.delivered()) {
                    fixture.rows.put(id, withDelivered(row, true));
                    updated++;
                }
            }
            return updated;
        });
        var pool = Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> fixture.target.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var f2 = pool.submit(() -> fixture.target.confirm(17L, List.of(2L)));
            awaitConfirmations(fixture.target, 1);
            var f3 = pool.submit(() -> fixture.target.confirm(17L, List.of(2L, 3L)));
            awaitConfirmations(fixture.target, 2);
            release.countDown();
            assertEquals(1, f1.get(5, TimeUnit.SECONDS));
            int total = f2.get(5, TimeUnit.SECONDS) + f3.get(5, TimeUnit.SECONDS);
            assertEquals(2, total);
            assertEquals(3, fixture.received);
            verify(fixture.localTemplates, times(2)).lockForConfirmation(17L);
            verify(fixture.localTx, times(3)).commit(any());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticConfirmNeverRetriesOnUnknownCommitRollbackFailureOutageOrError() throws Exception {
        for (Throwable fault : List.of(
                new TransactionSystemException("commit ack lost"),
                new DataAccessResourceFailureException("db down"),
                new TransientDataAccessResourceException("other transient error"),
                new AssertionError("fatal jvm error"))) {
            var localTemplates = mock(CouponTemplateMapper.class);
            var localIssues = mock(CouponIssueMapper.class);
            var localTx = mock(CouponIssueTransactions.class);
            var localLedger = new CouponIssueLedger(localTemplates, localIssues, wallet, holds, snapshots,
                    localTx, ids, metrics, mock(), true);
            when(localTemplates.incrReceivedBy(17L, 1)).thenReturn(1);
            when(localIssues.confirm(17L, List.of(1L))).thenReturn(1);
            when(localTx.commit(any())).thenAnswer(call -> {
                call.<Supplier<?>>getArgument(0).get();
                if (fault instanceof Error err) {
                    throw err;
                }
                throw (RuntimeException) fault;
            });
            assertSame(fault, assertThrows(Throwable.class, () -> localLedger.confirm(17L, List.of(1L))));
            verify(localTx, times(1)).commit(any());
            verify(localTemplates, never()).lockForConfirmation(17L);
        }

        var rollbackTemplates = mock(CouponTemplateMapper.class);
        var rollbackIssues = mock(CouponIssueMapper.class);
        var rollbackTx = mock(CouponIssueTransactions.class);
        var rollbackLedger = new CouponIssueLedger(rollbackTemplates, rollbackIssues, wallet, holds, snapshots,
                rollbackTx, ids, metrics, mock(), true);
        var rollbackFailure = new TransactionSystemException("rollback failed");
        when(rollbackTemplates.incrReceivedBy(17L, 1)).thenReturn(1);
        when(rollbackIssues.confirm(17L, List.of(1L))).thenReturn(0);
        when(rollbackTx.commit(any())).thenAnswer(call -> {
            assertThrows(RuntimeException.class, () -> call.<Supplier<?>>getArgument(0).get());
            throw rollbackFailure;
        });
        assertSame(rollbackFailure, assertThrows(TransactionSystemException.class, () -> rollbackLedger.confirm(17L, List.of(1L))));
        verify(rollbackTx, times(1)).commit(any());
        verify(rollbackTemplates, never()).lockForConfirmation(17L);

        var mergedTemplates = mock(CouponTemplateMapper.class);
        var mergedIssues = mock(CouponIssueMapper.class);
        var mergedTx = mock(CouponIssueTransactions.class);
        var mergedLedger = new CouponIssueLedger(mergedTemplates, mergedIssues, wallet, holds, snapshots,
                mergedTx, ids, metrics, mock(), true);
        var mergedFault = new TransactionSystemException("merged commit unknown");
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(mergedTemplates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenReturn(1);
        when(mergedIssues.confirm(eq(17L), anyList())).thenAnswer(call -> {
            List<Long> idList = call.getArgument(1);
            if (idList.equals(List.of(1L))) {
                entered.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }
            return idList.size();
        });
        when(mergedTx.commit(any())).thenAnswer(call -> {
            int count = (int) call.<Supplier<?>>getArgument(0).get();
            if (count == 2) {
                throw mergedFault;
            }
            return count;
        });
        var pool = Executors.newFixedThreadPool(3);
        try {
            var f1 = pool.submit(() -> mergedLedger.confirm(17L, List.of(1L)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var f2 = pool.submit(() -> mergedLedger.confirm(17L, List.of(2L)));
            awaitConfirmations(mergedLedger, 1);
            var f3 = pool.submit(() -> mergedLedger.confirm(17L, List.of(3L)));
            awaitConfirmations(mergedLedger, 2);
            release.countDown();
            assertEquals(1, f1.get(5, TimeUnit.SECONDS));
            var e2 = assertThrows(ExecutionException.class, () -> f2.get(5, TimeUnit.SECONDS));
            var e3 = assertThrows(ExecutionException.class, () -> f3.get(5, TimeUnit.SECONDS));
            assertSame(mergedFault, e2.getCause());
            assertSame(mergedFault, e3.getCause());
            verify(mergedTemplates, never()).lockForConfirmation(17L);
            verify(mergedTx, times(2)).commit(any());
            assertEquals(0, mergedLedger.queuedConfirmations(17L));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticAcceptAndConfirmShareTemplateTurnWithoutOverlappingRowLock() throws Exception {
        var inTransaction = new AtomicInteger();
        var overlapped = new AtomicBoolean();
        var acceptEntered = new CountDownLatch(1);
        var releaseAccept = new CountDownLatch(1);
        var localTemplates = mock(CouponTemplateMapper.class);
        var localIssues = mock(CouponIssueMapper.class);
        var localTx = mock(CouponIssueTransactions.class);
        var localLedger = new CouponIssueLedger(localTemplates, localIssues, wallet, holds, snapshots,
                localTx, ids, metrics, mock(), true);
        when(localTx.commit(any())).thenAnswer(call -> call.<Supplier<?>>getArgument(0).get());
        when(localIssues.insert(anyList())).thenAnswer(call -> call.<List<CouponIssue>>getArgument(0).size());
        when(localTemplates.findForPublish(17L)).thenAnswer(call -> {
            if (inTransaction.incrementAndGet() > 1) {
                overlapped.set(true);
            }
            acceptEntered.countDown();
            assertTrue(releaseAccept.await(5, TimeUnit.SECONDS));
            inTransaction.decrementAndGet();
            return template;
        });
        when(localTemplates.incrReceivedBy(eq(17L), org.mockito.ArgumentMatchers.anyInt())).thenAnswer(call -> {
            if (inTransaction.incrementAndGet() > 1) {
                overlapped.set(true);
            }
            inTransaction.decrementAndGet();
            return 1;
        });
        when(localIssues.confirm(eq(17L), anyList())).thenAnswer(call -> ((List<?>) call.getArgument(1)).size());
        var pool = Executors.newFixedThreadPool(3);
        try {
            var acceptFuture = pool.submit(() -> localLedger.acceptBatch(17, List.of(first, second)));
            assertTrue(acceptEntered.await(5, TimeUnit.SECONDS));
            var c1 = pool.submit(() -> localLedger.confirm(17L, List.of(10L)));
            awaitConfirmations(localLedger, 1);
            var c2 = pool.submit(() -> localLedger.confirm(17L, List.of(20L, 30L)));
            awaitConfirmations(localLedger, 2);
            releaseAccept.countDown();
            assertEquals(2, acceptFuture.get(5, TimeUnit.SECONDS).size());
            assertEquals(1, c1.get(5, TimeUnit.SECONDS));
            assertEquals(2, c2.get(5, TimeUnit.SECONDS));
            assertFalse(overlapped.get());
            verify(localTemplates, never()).lockForConfirmation(17L);
            verify(localTemplates, times(1)).incrReceivedBy(17L, 3);
            verify(localIssues).confirm(17L, List.of(10L, 20L, 30L));
            assertEquals(0, localLedger.queuedConfirmations(17L));
        } finally {
            releaseAccept.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void optimisticConfirmGaugeReflectsActualSwitchAndToleratesRegistrationFailures() {
        var defaultRegistry = new SimpleMeterRegistry();
        var optimisticRegistry = new SimpleMeterRegistry();
        try {
            var defaultLedger = new CouponIssueLedger(templates, issues, wallet, holds, snapshots,
                    transactions, ids, metrics, mock());
            var optimisticLedger = new CouponIssueLedger(templates, issues, wallet, holds, snapshots,
                    transactions, ids, metrics, mock(), true);
            defaultLedger.registerOptimisticConfirmGauge(defaultRegistry);
            optimisticLedger.registerOptimisticConfirmGauge(optimisticRegistry);
            assertEquals(0.0, defaultRegistry.get("mall.coupon.issue.optimistic_confirm").gauge().value());
            assertEquals(1.0, optimisticRegistry.get("mall.coupon.issue.optimistic_confirm").gauge().value());

            defaultLedger.bindOptimisticConfirmGauge(null);
            defaultLedger.registerOptimisticConfirmGauge(null);
            @SuppressWarnings("unchecked")
            ObjectProvider<MeterRegistry> failingProvider = mock(ObjectProvider.class);
            when(failingProvider.getIfUnique()).thenThrow(new IllegalStateException("provider failed"));
            defaultLedger.bindOptimisticConfirmGauge(failingProvider);
            MeterRegistry failingRegistry = mock(MeterRegistry.class);
            doThrow(new IllegalStateException("gauge failed"))
                    .when(failingRegistry).gauge(eq("mall.coupon.issue.optimistic_confirm"), eq(optimisticLedger), any());
            doThrow(new IllegalStateException("counter failed"))
                    .when(failingRegistry).counter("mall.checkout.optimization.hits", "path", "optimistic_confirm");
            optimisticLedger.registerOptimisticConfirmGauge(failingRegistry);
        } finally {
            defaultRegistry.close();
            optimisticRegistry.close();
        }
    }

    @Test
    void optimisticConfirmHitCounterCountsOnlyCommittedOptimisticRows() {
        var registry = new SimpleMeterRegistry();
        var legacyRegistry = new SimpleMeterRegistry();
        try {
            var fixture = new ConfirmTxFixture(10, 0, true);
            fixture.target.registerOptimisticConfirmGauge(registry);
            var hits = registry.get("mall.checkout.optimization.hits").tag("path", "optimistic_confirm").counter();
            assertEquals(0.0, hits.count());

            fixture.addRow(1L, 17L, false, false);
            fixture.addRow(2L, 17L, false, false);
            fixture.addRow(3L, 17L, false, false);
            fixture.addRow(4L, 17L, false, false);
            var countInsideTx = new AtomicInteger(-1);
            doAnswer(call -> {
                List<Long> idList = call.getArgument(1);
                if (idList.equals(List.of(1L, 2L))) {
                    countInsideTx.set((int) hits.count());
                }
                int updated = 0;
                for (var id : new LinkedHashSet<>(idList)) {
                    var row = fixture.rows.get(id);
                    if (row != null && row.templateId() == 17L && !row.delivered() && !fixture.futureAccepted.contains(id)) {
                        fixture.rows.put(id, withDelivered(row, true));
                        updated++;
                    }
                }
                return updated;
            }).when(fixture.localIssues).confirm(eq(17L), anyList());

            assertEquals(2, fixture.target.confirm(17L, List.of(1L, 2L)));
            assertEquals(0, countInsideTx.get());
            assertEquals(2.0, hits.count());

            assertEquals(1, fixture.target.confirm(17L, List.of(1L, 3L)));
            assertEquals(2.0, hits.count());

            var commitFailure = new TransactionSystemException("commit ack lost");
            doAnswer(call -> {
                call.<Supplier<?>>getArgument(0).get();
                throw commitFailure;
            }).when(fixture.localTx).commit(any());
            assertSame(commitFailure, assertThrows(TransactionSystemException.class,
                    () -> fixture.target.confirm(17L, List.of(4L))));
            assertEquals(2.0, hits.count());

            var legacyFixture = new ConfirmTxFixture(4, 0, false);
            legacyFixture.target.registerOptimisticConfirmGauge(legacyRegistry);
            var legacyHits = legacyRegistry.get("mall.checkout.optimization.hits")
                    .tag("path", "optimistic_confirm").counter();
            legacyFixture.addRow(1L, 17L, false, false);
            assertEquals(1, legacyFixture.target.confirm(17L, List.of(1L)));
            assertEquals(0.0, legacyHits.count());

            var brokenCounterFixture = new ConfirmTxFixture(4, 0, true);
            MeterRegistry mockRegistry = mock(MeterRegistry.class);
            Counter brokenCounter = mock(Counter.class);
            when(mockRegistry.counter("mall.checkout.optimization.hits", "path", "optimistic_confirm"))
                    .thenReturn(brokenCounter);
            doThrow(new IllegalStateException("increment failed")).when(brokenCounter).increment(2.0);
            brokenCounterFixture.target.registerOptimisticConfirmGauge(mockRegistry);
            brokenCounterFixture.addRow(1L, 17L, false, false);
            brokenCounterFixture.addRow(2L, 17L, false, false);
            assertEquals(2, brokenCounterFixture.target.confirm(17L, List.of(1L, 2L)));
            verify(brokenCounter).increment(2.0);
        } finally {
            registry.close();
            legacyRegistry.close();
        }
    }
}
