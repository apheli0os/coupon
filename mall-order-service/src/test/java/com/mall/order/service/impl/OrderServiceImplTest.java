package com.mall.order.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.order.service.OrderCommitMetrics;
import com.mall.order.service.SeckillOrderBatchFailure;
import com.mall.order.service.LocalPayments;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockBatchResult.Entry;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.LegacyStockReturn;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.Claim;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.feign.CouponLockBatchReply;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.common.seckill.ReleaseReason;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionSynchronizationUtils;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderServiceImplTest {

    private SeckillOrderMapper orderMapper;
    private StringRedisTemplate stringRedisTemplate;
    private ValueOperations<String, String> valueOps;
    private LuaScriptExecutor luaExecutor;
    private TransactionTemplate transactionTemplate;
    private OrderCommitMetrics commitMetrics;
    private CouponFeignClient couponFeignClient;
    private SeckillReservationStore reservations;
    private final ReleasedReservationMapper receipts = mock(ReleasedReservationMapper.class);
    private final LocalPayments payments = mock(LocalPayments.class);
    private final AdmissionFeignClient admissions = mock(AdmissionFeignClient.class);
    private OrderServiceImpl orderService;

    @BeforeEach
    void setUp() {
        orderMapper = mock(SeckillOrderMapper.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock();
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOps);
        luaExecutor = mock(LuaScriptExecutor.class);
        transactionTemplate = mock(TransactionTemplate.class);
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(mock(TransactionStatus.class));
        });
        commitMetrics = mock(OrderCommitMetrics.class);
        couponFeignClient = mock(CouponFeignClient.class);
        reservations = mock(SeckillReservationStore.class);
        orderService = new OrderServiceImpl(
                orderMapper, stringRedisTemplate, luaExecutor, transactionTemplate,
                commitMetrics, couponFeignClient, reservations, receipts, admissions, payments);
    }


    @Test
    void durableBatchInsertsStrictlyWithoutLookupsAndMeasuresEachDistinctOwnerAfterCommit() {
        var one = durableMessage("one", 1);
        var two = durableMessage("two", 2);
        one.setProducerSendMillis(10L);
        two.setProducerSendMillis(20L);
        when(orderMapper.insertBatchStrict(anyList())).thenAnswer(call -> {
            verifyNoInteractions(commitMetrics);
            return 2;
        });

        orderService.createDurableSeckillOrders(null);
        orderService.createDurableSeckillOrders(List.of());
        orderService.createDurableSeckillOrders(List.of(one, durableMessage("one", 1), two));

        verify(orderMapper).insertBatchStrict(argThat(orders ->
                orders.stream().map(SeckillOrder::getOrderId).toList().equals(List.of("one", "two"))
                        && orders.stream().allMatch(order -> Integer.valueOf(1).equals(order.getEventFlags()))));
        verify(orderMapper, never()).findOwned(any(), anyLong());
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(commitMetrics).record(eq(10L), anyLong(), anyLong());
        verify(commitMetrics).record(eq(20L), anyLong(), anyLong());
        verifyNoInteractions(luaExecutor, reservations);
    }

    @Test
    void oneRedeliveryOnlyRetriesFreshOrdersInOneStrictBatch() {
        var batch = java.util.stream.IntStream.rangeClosed(1, 256)
                .mapToObj(user -> durableMessage("id-" + user, user)).toList();
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(new DuplicateKeyException("replay")).thenReturn(255);
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(sampleOrder("id-256", 10L, 256L)));

        orderService.createDurableSeckillOrders(batch);

        verify(orderMapper).findOwnedBatch(argThat(rows -> rows.size() == 256));
        verify(orderMapper).insertBatchStrict(argThat(rows -> rows.size() == 255
                && rows.stream().noneMatch(row -> "id-256".equals(row.getOrderId()))));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(commitMetrics, times(255)).record(any(), anyLong(), anyLong());
    }

    @Test
    void fullyReplayedBatchDoesNotWriteOrCountOrdersTwice() {
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(new DuplicateKeyException("replay"));
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(
                sampleOrder("two", 10L, 2L), sampleOrder("one", 10L, 1L)));
        orderService.createDurableSeckillOrders(List.of(durableMessage("one", 1), durableMessage("two", 2)));
        verify(orderMapper).insertBatchStrict(anyList());
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verifyNoInteractions(commitMetrics);
    }

    @Test
    void strictRetryFailurePreservesOriginalIndexAcrossSkippedReplays() {
        var error = new DataIntegrityViolationException("constraint");
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(new DuplicateKeyException("replay")).thenThrow(error);
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(sampleOrder("replay", 10L, 1L)));
        when(orderMapper.insert(argThat((SeckillOrder row) -> "bad".equals(row.getOrderId())))).thenThrow(error);
        var replay = durableMessage("replay", 1);
        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(replay, replay, durableMessage("valid", 2), durableMessage("bad", 3), durableMessage("suffix", 4))));
        assertEquals(3, failure.index());
        assertSame(error, failure.getCause());
        verify(orderMapper, times(2)).insert(any(SeckillOrder.class));
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void sameIdAcrossShardsStopsAtTheSecondOwnerWithoutInsertingTheSuffix() {
        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(durableMessage("same", 1), durableMessage("same", 5), durableMessage("suffix", 6))));
        assertEquals(1, failure.index());
        assertTrue(failure.getCause() instanceof DuplicateKeyException);
        verify(orderMapper).insertBatchStrict(argThat(rows -> rows.size() == 1 && rows.get(0).getUserId() == 1L));
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void durableBatchReplaysTheOwnedOrderAndIsolatesMismatchedOwnerAtTheOriginalIndex() {
        var replay = durableMessage("existing", 1);
        var prefix = durableMessage("prefix", 2);
        var mismatch = durableMessage("occupied", 3);
        var conflict = new DuplicateKeyException("primary key");
        when(orderMapper.findOwned("existing", 1)).thenReturn(sampleOrder("existing", 1L, 1L));
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(conflict);
        when(orderMapper.insert(argThat((SeckillOrder order) -> !"prefix".equals(order.getOrderId())))).thenThrow(conflict);

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(replay, replay, prefix, mismatch, durableMessage("suffix", 4))));

        assertEquals(3, failure.index());
        assertSame(conflict, failure.getCause());
        verify(orderMapper).insertBatchStrict(argThat(orders ->
                orders.stream().map(SeckillOrder::getUserId).toList().equals(List.of(1L, 2L, 3L, 4L))));
        verify(orderMapper, times(3)).insert(any(SeckillOrder.class));
        verify(orderMapper).findOwned("existing", 1);
        verify(orderMapper).findOwned("occupied", 3);
        verify(orderMapper, never()).findOwned("prefix", 2);
        verify(orderMapper, never()).findOwned("suffix", 4);
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void durableBatchIsolatesDuplicateWithoutAnOwnerAtItsOriginalIndex() {
        var poison = durableMessage("poison", 2);
        poison.setUserId(null);
        var duplicate = new DuplicateKeyException("primary key");
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(duplicate);
        when(orderMapper.insert(argThat((SeckillOrder order) -> "poison".equals(order.getOrderId())))).thenThrow(duplicate);

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(durableMessage("valid", 1), poison, durableMessage("suffix", 3))));

        assertEquals(1, failure.index());
        assertSame(duplicate, failure.getCause());
        verify(orderMapper, never()).findOwned(any(), anyLong());
        verify(orderMapper, times(2)).insert(any(SeckillOrder.class));
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void durableBatchRetriesPrefixIndividuallyAndIsolatesANonDuplicateConstraintFailure() {
        var constraint = new DataIntegrityViolationException("NOT NULL rejected by database");
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(constraint);
        when(orderMapper.insert(argThat((SeckillOrder order) -> order.getUserId() == 2L))).thenThrow(constraint);

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(durableMessage("valid", 1), durableMessage("invalid", 2), durableMessage("suffix", 3))));

        assertEquals(1, failure.index());
        assertSame(constraint, failure.getCause());
        verify(commitMetrics).record(any(), anyLong(), anyLong());
        verify(orderMapper, never()).findOwned("suffix", 3);
    }

    @Test
    void durableBatchPropagatesDatabaseOutageWithoutIsolatingARecord() {
        var outage = new DataAccessResourceFailureException("database unavailable");
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(outage);

        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> orderService.createDurableSeckillOrders(List.of(durableMessage("fresh", 1)))));
        verify(orderMapper, never()).findOwned(any(), anyLong());
        verifyNoInteractions(commitMetrics);
    }

    @Test
    void batchExpiryDoesNotReleaseAPaymentThatWonTheRace() {
        var page = List.of(sampleOrder("paid", 10, 11), sampleOrder("expired", 10, 12));
        when(orderMapper.cancelExpiredBatch(10, page)).thenReturn(1);
        orderService.cancelExpiredBatch(10, page);
        verifyNoInteractions(admissions);
        verify(orderMapper, never()).markRestoredBatch(anyLong(), anyList());
    }

    @Test
    void onlyConfirmedReturnsGetTheRestoredFlagAndTheRestRemainRetryable() {
        var first = sampleOrder("A", 10, 11);
        var second = sampleOrder("B", 10, 12);
        first.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        second.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        var page = List.of(first, second);
        when(orderMapper.cancelExpiredBatch(10, page)).thenReturn(2);
        when(admissions.releaseBatch(eq(10L), anyList())).thenReturn(R.ok(List.of("A")), R.ok(List.of("A", "B")));
        assertThrows(IllegalStateException.class, () -> orderService.cancelExpiredBatch(10, page));
        verify(orderMapper).markRestoredBatch(10, List.of(first));
        orderService.restoreCancelledBatch(10, page);
        verify(orderMapper).markRestoredBatch(10, page);
    }

    @Test
    void redisBatchRetainsTheOriginalBucketAndMarksOnlyAcknowledgedReturns() {
        var first = sampleOrder("A", 10, 11);
        var second = sampleOrder("B", 10, 12);
        second.setStockBucket(0);
        var page = List.of(first, second);
        var requests = List.of(new LegacyStockReturn("A", 11, 10, 3), new LegacyStockReturn("B", 12, 10, 0));
        when(orderMapper.cancelExpiredBatch(10, page)).thenReturn(2);
        when(admissions.releaseLegacyBatch(10, requests)).thenReturn(R.ok(List.of("B")), R.ok(List.of("A", "B")));
        assertThrows(IllegalStateException.class, () -> orderService.cancelExpiredBatch(10, page));
        verify(orderMapper).markRestoredBatch(10, List.of(second));
        orderService.restoreCancelledBatch(10, page);
        verify(orderMapper).markRestoredBatch(10, page);
        verify(admissions, never()).releaseBatch(anyLong(), anyList());
    }

    @Test
    void rejectsMixedOrAmbiguousOwnersBeforeBatchMutation() {
        var first = sampleOrder("A", 10, 11);
        var second = sampleOrder("B", 10, 12);
        var page = List.of(first, second);
        second.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        assertThrows(IllegalArgumentException.class, () -> orderService.cancelExpiredBatch(10, page));
        second.setStockBucket(16);
        assertThrows(IllegalArgumentException.class, () -> orderService.restoreCancelledBatch(10, page));
        second.setStockBucket(0);
        second.setOrderId("A");
        assertThrows(IllegalArgumentException.class, () -> orderService.cancelExpiredBatch(10, page));
        assertThrows(IllegalArgumentException.class, () -> orderService.restoreCancelledBatch(8, List.of(first)));
        verifyNoInteractions(orderMapper, admissions);
    }

    @Test
    void unknownSqlFailureIsNotTreatedAsAPoisonRecord() {
        var outage = new UncategorizedSQLException("insert", "insert", new SQLException("network unavailable", "08006"));
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(outage);
        assertSame(outage, assertThrows(UncategorizedSQLException.class,
                () -> orderService.createDurableSeckillOrders(List.of(durableMessage("fresh", 1)))));
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verifyNoInteractions(commitMetrics);
    }

    @Test
    void durableBatchIsolatesAnUncategorizedMysqlSignalAtItsOriginalIndex() {
        var signal = new UncategorizedSQLException("insert", "INSERT INTO seckill_order", new SQLException("trigger", "45000", 1644));
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(signal);
        when(orderMapper.insert(argThat((SeckillOrder order) -> order.getUserId() == 2L))).thenThrow(signal);

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createDurableSeckillOrders(
                List.of(durableMessage("valid", 1), durableMessage("invalid", 2), durableMessage("suffix", 3))));

        assertEquals(1, failure.index());
        assertSame(signal, failure.getCause());
        verify(orderMapper, times(2)).insert(any(SeckillOrder.class));
        verify(orderMapper, never()).findOwned(any(), anyLong());
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void infrastructureFailureDuringIndividualRetryStillPropagatesForWholeBatchRetry() {
        var outage = new DataAccessResourceFailureException("database lost during retry");
        when(orderMapper.insertBatchStrict(anyList())).thenThrow(new DuplicateKeyException("possible replay"));
        when(orderMapper.insert(any(SeckillOrder.class))).thenThrow(outage);

        assertSame(outage, assertThrows(DataAccessResourceFailureException.class,
                () -> orderService.createDurableSeckillOrders(List.of(durableMessage("fresh", 1)))));
        verify(orderMapper, never()).findOwned(any(), anyLong());
        verifyNoInteractions(commitMetrics);
    }

    private SeckillOrderMessage durableMessage(String id, long user) {
        var message = sampleMessage(id, 10L, user);
        message.setDurableAdmission(true);
        return message;
    }

    @Test
    void ordinaryMessageCarriesQuantityAndAuthoritativeMerchantIntoAStandaloneOrder() {
        var msg = sampleMessage("ORD-N",2001L,1001L);
        msg.setDurableAdmission(true);
        msg.setActivityId(null);
        msg.setMerchantId(77L);
        msg.setQuantity(3);
        msg.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        orderService.createSeckillOrder(msg);
        var inserted = ArgumentCaptor.forClass(SeckillOrder.class);
        verify(orderMapper).insert(inserted.capture());
        assertNull(inserted.getValue().getActivityId());
        assertEquals(77L,inserted.getValue().getMerchantId());
        assertEquals(new BigDecimal("17997.00"),inserted.getValue().getPayAmount());
        assertEquals(1,inserted.getValue().getEventFlags());
        verifyNoInteractions(luaExecutor,reservations);
    }

    @Test
    void completesEveryReservationWithoutOwnershipLookupWhenAllRowsWereInserted() {
        var first = trackedMessage("first", 10L, 11L);
        var second = trackedMessage("second", 10L, 12L);
        var messages = List.of(first, second);
        when(reservations.claimBatchForCreation(10L, messages)).thenReturn(List.of(Claim.FIRST, Claim.RESUMED));
        when(orderMapper.insertBatchIgnore(anyList())).thenReturn(2);

        orderService.createSeckillOrders(messages);

        verify(orderMapper, never()).findOwnedBatch(anyList());
        verify(reservations).completeBatch(10L, List.of("first", "second"));
        verify(commitMetrics, times(2)).record(any(), anyLong(), anyLong());
    }

    @Test
    void batchesTrackedOrdersAcrossActivitiesAndReportsFirstConflictAfterCompletingVerifiedOwners() {
        var winner = trackedMessage("winner", 10L, 11L);
        var conflict = trackedMessage("conflict", 10L, 11L);
        var duplicate = trackedMessage("winner", 10L, 11L);
        var replay = trackedMessage("replay", 20L, 22L);
        var wrongActivity = trackedMessage("winner", 20L, 11L);
        var secondWinner = trackedMessage("second-winner", 20L, 24L);
        when(reservations.claimBatchForCreation(10L, List.of(winner, conflict)))
                .thenReturn(List.of(Claim.FIRST, Claim.RESUMED));
        when(reservations.claimBatchForCreation(20L, List.of(replay, wrongActivity, secondWinner)))
                .thenReturn(List.of(Claim.REJECTED, Claim.RESUMED, Claim.RESUMED));
        when(orderMapper.insertBatchIgnore(anyList())).thenReturn(2);
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(sampleOrder("winner", 10L, 11L),
                sampleOrder("conflict", 20L, 22L), sampleOrder("replay", 20L, 22L), sampleOrder("second-winner", 20L, 24L)));

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createSeckillOrders(
                List.of(winner, duplicate, conflict, replay, wrongActivity, secondWinner)));
        assertEquals(2, failure.index());
        assertTrue(failure.getCause() instanceof DuplicateKeyException);

        var insert = ArgumentCaptor.<List<SeckillOrder>>captor();
        var lookup = ArgumentCaptor.<List<SeckillOrder>>captor();
        var calls = inOrder(orderMapper, reservations);
        calls.verify(orderMapper).insertBatchIgnore(insert.capture());
        calls.verify(orderMapper).findOwnedBatch(lookup.capture());
        calls.verify(reservations).completeBatch(10L, List.of("winner"));
        calls.verify(reservations).completeBatch(20L, List.of("second-winner"));
        assertEquals(List.of("winner", "conflict", "winner", "second-winner"),
                insert.getValue().stream().map(SeckillOrder::getOrderId).toList());
        assertEquals(List.of("winner", "conflict", "winner", "second-winner"),
                lookup.getValue().stream().map(SeckillOrder::getOrderId).toList());
        assertEquals(1, insert.getValue().get(0).getEventFlags());
        verify(transactionTemplate).execute(any());
    }

    @Test
    void fallsBackToSingleOrderRecoveryForClaimFailureAndOtherAdmissionProtocols() {
        var replay = trackedMessage("replay", 10L, 11L);
        var legacy = sampleMessage("legacy", 20L, 22L);
        var durable = trackedMessage("durable", 30L, 33L);
        durable.setDurableAdmission(true);
        var unavailable = new IllegalStateException("Redis unavailable");
        when(reservations.claimBatchForCreation(10L, List.of(replay))).thenThrow(unavailable);
        when(reservations.claimForCreation(replay)).thenThrow(unavailable);
        when(orderMapper.findOwned("replay", 11L)).thenReturn(sampleOrder("replay", 10L, 11L));
        when(orderMapper.findOwned("legacy", 22L)).thenReturn(sampleOrder("legacy", 20L, 22L));

        orderService.createSeckillOrders(List.of(replay, legacy, durable));

        verify(reservations).complete(10L, "replay");
        verify(orderMapper).findOwned("legacy", 22L);
        verify(orderMapper).findOwned("durable", 33L);
        verify(orderMapper).insert(any(SeckillOrder.class));
        verify(orderMapper, never()).insertBatchIgnore(anyList());
        verifyNoInteractions(transactionTemplate);
    }

    @Test
    void acceptsALaterMatchingRecordWithTheSameOrderIdAndToleratesFailedRedisCleanup() {
        var wrongUser = trackedMessage("replay", 10L, 12L);
        var valid = trackedMessage("replay", 10L, 11L);
        when(reservations.claimBatchForCreation(10L, List.of(wrongUser, valid))).thenReturn(List.of(Claim.REJECTED, Claim.RESUMED));
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(sampleOrder("replay", 10L, 11L)));
        doThrow(new IllegalStateException("Redis unavailable")).when(reservations).completeBatch(10L, List.of("replay"));

        orderService.createSeckillOrders(List.of(wrongUser, valid));

        var inserted = ArgumentCaptor.<List<SeckillOrder>>captor();
        verify(orderMapper).insertBatchIgnore(inserted.capture());
        assertEquals(List.of(11L), inserted.getValue().stream().map(SeckillOrder::getUserId).toList());
        verify(reservations).completeBatch(10L, List.of("replay"));
        verify(commitMetrics).record(any(), anyLong(), anyLong());
    }

    @Test
    void doesNotCompleteARejectedClaimOrAnOrderWithTheWrongBucket() {
        var rejected = trackedMessage("rejected", 10L, 11L);
        var conflict = trackedMessage("conflict", 10L, 12L);
        var existing = sampleOrder("conflict", 10L, 12L);
        existing.setStockBucket(4);
        when(reservations.claimBatchForCreation(10L, List.of(rejected, conflict))).thenReturn(List.of(Claim.REJECTED, Claim.FIRST));
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(existing));

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createSeckillOrders(List.of(rejected, conflict)));

        assertEquals(1, failure.index());
        verify(reservations, never()).completeBatch(anyLong(), anyList());
        verifyNoInteractions(commitMetrics);
    }

    @Test
    void leavesClaimsRecoverableIfTheTransactionFails() {
        var message = trackedMessage("winner", 10L, 11L);
        when(reservations.claimBatchForCreation(10L, List.of(message))).thenReturn(List.of(Claim.FIRST));
        when(orderMapper.findOwnedBatch(anyList())).thenThrow(new DataAccessResourceFailureException("lookup failed"));

        assertThrows(DataAccessResourceFailureException.class, () -> orderService.createSeckillOrders(List.of(message)));

        verify(orderMapper).insertBatchIgnore(anyList());
        verify(reservations, never()).completeBatch(anyLong(), anyList());
        verifyNoInteractions(commitMetrics);
    }

    @Test
    void aFallbackFailureDoesNotDiscardEarlierBatchRecords() {
        var tracked = trackedMessage("winner", 10L, 11L);
        var legacy = sampleMessage("legacy", 20L, 22L);
        when(reservations.claimBatchForCreation(10L, List.of(tracked))).thenReturn(List.of(Claim.FIRST));
        when(orderMapper.findOwned("legacy", 22L)).thenThrow(new DataAccessResourceFailureException("lookup failed"));
        when(orderMapper.findOwnedBatch(anyList())).thenReturn(List.of(sampleOrder("winner", 10L, 11L)));

        var failure = assertThrows(SeckillOrderBatchFailure.class, () -> orderService.createSeckillOrders(List.of(tracked, legacy)));

        assertEquals(1, failure.index());
        verify(reservations).completeBatch(10L, List.of("winner"));
    }

    @Test
    void skipsEmptyBatches() {
        orderService.createSeckillOrders(null);
        orderService.createSeckillOrders(List.of());

        verifyNoInteractions(reservations, orderMapper, transactionTemplate);
    }

    @Test
    void onlyAnExactConcurrentDurableInsertCanBeTreatedAsDelivered() {
        var msg = sampleMessage("ORD-C",2001L,1001L);
        msg.setDurableAdmission(true);
        msg.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        when(orderMapper.insert(any(SeckillOrder.class))).thenThrow(new DuplicateKeyException("occupied"));
        assertThrows(DuplicateKeyException.class, () -> orderService.createSeckillOrder(msg));
        when(orderMapper.findOwned("ORD-C",1001L)).thenReturn(null,sampleOrder("ORD-C",2001L,1001L));
        orderService.createSeckillOrder(msg);
        verifyNoInteractions(luaExecutor,reservations,commitMetrics);
    }

    @Test
    void legacyActivityConflictCannotConsumeAnotherOrdersToken() {
        var message = sampleMessage("LEGACY-1",2001L,1001L);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),anyList(),any(),any())).thenReturn(List.of(1L,0L));
        when(luaExecutor.parse(List.of(1L,0L))).thenReturn(new long[]{1,0});
        when(orderMapper.insert(any(SeckillOrder.class))).thenThrow(new DuplicateKeyException("activity already sold to user"));
        assertThrows(DuplicateKeyException.class, () -> orderService.createSeckillOrder(message));
        verifyNoInteractions(valueOps);
        verify(luaExecutor,never()).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE),anyList(),any(),any());
        when(orderMapper.findOwned("LEGACY-1",1001L)).thenReturn(null,sampleOrder("LEGACY-1",2001L,1001L));
        orderService.createSeckillOrder(message);
        verify(valueOps).set(any(),eq("CONSUMED:LEGACY-1"),any(Duration.class));
    }

    @Test
    void cancelledOrdinaryOrderWaitsForPositiveStockAcknowledgement() {
        var order = sampleOrder("ORD-R",2001L,1001L);
        order.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        order.setActivityId(null);
        when(admissions.release(0L,1001L,"ORD-R")).thenReturn(R.ok(false),R.ok(true));
        assertThrows(IllegalStateException.class, () -> orderService.restoreStockForCancelledOrder(order));
        verify(orderMapper,never()).markStockRestored("ORD-R",1001L);
        orderService.restoreStockForCancelledOrder(order);
        verify(orderMapper).markStockRestored("ORD-R",1001L);
        verifyNoInteractions(luaExecutor);
    }

    @Test
    void missingOrderReturnsOnlyItsOwnArchivedRelease() {
        when(receipts.find(1001L, 2001L, "old")).thenReturn(ReleaseReason.DISPATCH_UNCONFIRMED);
        var result = orderService.queryResult(2001L, 1001L, "old");
        assertNull(result.getOrderId());
        assertEquals("old", result.getReceiptOrderId());
        assertEquals(ReleaseReason.DISPATCH_UNCONFIRMED, result.getReleaseReason());
        assertNull(orderService.queryResult(2001L, 1002L, "old"));
        assertNull(orderService.queryResult(2001L, 1001L, "new"));
        assertNull(orderService.queryResult(2002L, 1001L, "old"));
    }

    @Test
    void createSeckillOrder_shouldRejectAndTriggerExpireCompensationWhenTokenMissing() {
        SeckillOrderMessage msg = sampleMessage("ORD-1", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-1", 1001L)).thenReturn(null);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM), anyList(), any(), any()))
                .thenReturn(List.of(0L, 0L));
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE), anyList(), any(), any()))
                .thenReturn(List.of(0L, 10L));
        when(luaExecutor.parse(List.of(0L, 0L))).thenReturn(new long[]{0L, 0L});
        when(luaExecutor.parse(List.of(0L, 10L))).thenReturn(new long[]{0L, 10L});

        orderService.createSeckillOrder(msg);

        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(luaExecutor).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE),
                anyList(), eq("1001"), any());
    }

    @Test
    void createSeckillOrder_shouldInsertMarkConsumedAndPersistPendingEventWhenTokenClaimed() {
        SeckillOrderMessage msg = sampleMessage("ORD-2", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-2", 1001L)).thenReturn(null);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM), anyList(), any(), any()))
                .thenReturn(List.of(1L, 0L));
        when(luaExecutor.parse(List.of(1L, 0L))).thenReturn(new long[]{1L, 0L});

        orderService.createSeckillOrder(msg);

        ArgumentCaptor<SeckillOrder> orderCaptor = ArgumentCaptor.forClass(SeckillOrder.class);
        verify(orderMapper).insert(orderCaptor.capture());
        assertEquals("SKU-2026-001", orderCaptor.getValue().getProductCode());
        assertEquals(BigDecimal.ZERO, orderCaptor.getValue().getDiscountAmount());
        assertEquals(new BigDecimal("5999.00"), orderCaptor.getValue().getPayAmount());
        verify(valueOps).set(eq("seckill:{2001}:token:ORD-2"), eq("CONSUMED:ORD-2"), any(Duration.class));
        assertEquals(1, orderCaptor.getValue().getEventFlags());
        verify(commitMetrics).record(eq(msg.getProducerSendMillis()), org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void createSeckillOrder_shouldRejectReleasedReservationWithoutLegacyCompensation() {
        SeckillOrderMessage message = sampleMessage("ORD-RELEASED", 2001L, 1001L);
        message.setReservationTracked(true);
        when(reservations.claimForCreation(message)).thenReturn(Claim.REJECTED);

        orderService.createSeckillOrder(message);

        verify(reservations).claimForCreation(message);
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(luaExecutor, never()).execute(eq(LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE), anyList(), any(), any());
    }

    @Test
    void createSeckillOrder_shouldCompleteReservationWhenRetryFindsCommittedOrder() {
        SeckillOrderMessage message = sampleMessage("ORD-RECOVER", 2001L, 1001L);
        message.setReservationTracked(true);
        when(reservations.claimForCreation(message)).thenReturn(Claim.RESUMED);
        when(orderMapper.findOwned("ORD-RECOVER", 1001L)).thenReturn(sampleOrder("ORD-RECOVER", 2001L, 1001L));

        orderService.createSeckillOrder(message);

        verify(reservations).complete(2001L, "ORD-RECOVER");
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
    }

    @Test
    void duplicateWithinAnOuterTransactionCompletesOnlyAfterCommit() {
        var message = sampleMessage("ORD-OUTER", 2001L, 1001L);
        message.setReservationTracked(true);
        when(reservations.claimForCreation(message)).thenReturn(Claim.RESUMED);
        when(orderMapper.findOwned("ORD-OUTER", 1001L)).thenReturn(sampleOrder("ORD-OUTER", 2001L, 1001L));
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            orderService.createSeckillOrder(message);
            verify(reservations, never()).complete(2001L, "ORD-OUTER");
            TransactionSynchronizationUtils.triggerAfterCommit();
            verify(reservations).complete(2001L, "ORD-OUTER");
        } finally {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    void failedClaimCanSkipOnlyAnAlreadyPersistedOrder() {
        var message = sampleMessage("ORD-REDIS-RETRY", 2001L, 1001L);
        message.setReservationTracked(true);
        when(reservations.claimForCreation(message)).thenThrow(new DataAccessResourceFailureException("redis unavailable"));
        when(orderMapper.findOwned(message.getOrderId(), message.getUserId()))
                .thenReturn(null, sampleOrder(message.getOrderId(), 2001L, 1001L));
        assertThrows(DataAccessResourceFailureException.class, () -> orderService.createSeckillOrder(message));
        orderService.createSeckillOrder(message);
        verify(orderMapper, never()).insert(any(SeckillOrder.class));
        verify(reservations).complete(message.getActivityId(), message.getOrderId());
    }

    @Test
    void firstClaimInsertsWithoutLookupAndRetriesStillCheckMysql() {
        var message = sampleMessage("ORD-FIRST", 2001L, 1001L);
        message.setReservationTracked(true);
        when(reservations.claimForCreation(message)).thenReturn(Claim.FIRST, Claim.RESUMED);
        var failure = new DataAccessResourceFailureException("insert failed");
        when(orderMapper.insert(any(SeckillOrder.class))).thenThrow(failure).thenReturn(1);
        assertThrows(DataAccessResourceFailureException.class, () -> orderService.createSeckillOrder(message));
        verify(orderMapper, never()).findOwned(message.getOrderId(), message.getUserId());
        verify(reservations, never()).complete(message.getActivityId(), message.getOrderId());
        orderService.createSeckillOrder(message);
        verify(orderMapper).findOwned(message.getOrderId(), message.getUserId());
        verify(reservations).complete(message.getActivityId(), message.getOrderId());
    }

    @Test
    void scopedOrderOperationsHideOtherOwnersAndAdminCanReadThem() {
        SeckillOrder order = sampleOrder("ORD-3", 2001L, 1001L);
        when(orderMapper.selectById("ORD-3")).thenReturn(order);

        int missing = ResultCode.ORDER_NOT_FOUND.getCode();
        assertEquals(missing, assertThrows(BizException.class,
                () -> orderService.findByOrderIdForUser("ORD-3", 2002L, false)).getCode());
        assertEquals(missing, assertThrows(BizException.class,
                () -> orderService.cancel("ORD-3", 2002L, false)).getCode());
        assertEquals(missing, assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-3", 2002L, 77L)).getCode());
        verify(orderMapper, never()).selectById("ORD-3");
        verify(orderMapper, never()).pay("ORD-3", 2002L);
        assertEquals(order, orderService.findByOrderIdForUser("ORD-3", 2002L, true));
    }

    @Test
    void cancellationMarksLegacyStockOnlyAfterTheAuthorityConfirmsIt() {
        SeckillOrder order = sampleOrder("ORD-5", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-5", 1001L)).thenReturn(order);
        when(orderMapper.cancel("ORD-5", 1001L)).thenReturn(1);
        when(admissions.releaseLegacy(2001, 1001, "ORD-5", 3)).thenReturn(R.ok(true));

        orderService.cancel("ORD-5", 1001L, false);

        verify(orderMapper).cancel("ORD-5", 1001L);
        verify(orderMapper).markStockRestored("ORD-5", 1001L);
        verifyNoInteractions(luaExecutor);
    }

    @Test
    void failedOrUnconfirmedLegacyReleaseCanBeRetriedFromTheOrderRow() {
        SeckillOrder order = sampleOrder("ORD-6", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-6", 1001L)).thenReturn(order);
        when(orderMapper.cancel("ORD-6", 1001L)).thenReturn(1);
        when(admissions.releaseLegacy(2001, 1001, "ORD-6", 3))
                .thenThrow(new IllegalStateException("release response lost")).thenReturn(R.ok(false)).thenReturn(R.ok(true));

        orderService.cancel("ORD-6", 1001L, false);
        assertThrows(IllegalStateException.class, () -> orderService.restoreStockForCancelledOrder(order));
        verify(orderMapper, never()).markStockRestored("ORD-6", 1001L);
        orderService.restoreStockForCancelledOrder(order);
        verify(orderMapper).markStockRestored("ORD-6", 1001L);
        verifyNoInteractions(luaExecutor);
    }

    @Test
    void createSeckillOrder_redeliveryOfCancelledOrderMustNotOverwriteNewOrdersToken() {
        Map<String, String> redisStore = new HashMap<>();
        Map<String, SeckillOrder> dbOrders = new HashMap<>();

        SeckillOrder cancelledOrd1 = sampleOrder("ORD-1", 2001L, 1001L);
        cancelledOrd1.setStatus(2);
        cancelledOrd1.setStockRestored(1);
        dbOrders.put("ORD-1", cancelledOrd1);

        String ord2TokenKey = RedisKey.seckillOrderToken(2001L, "ORD-2");
        redisStore.put(ord2TokenKey, "ORD-2");

        when(orderMapper.findOwned(any(), eq(1001L))).thenAnswer(inv -> dbOrders.get(inv.getArgument(0)));
        when(orderMapper.insert(any(SeckillOrder.class))).thenAnswer(inv -> {
            SeckillOrder o = inv.getArgument(0);
            dbOrders.put(o.getOrderId(), o);
            return 1;
        });
        org.mockito.Mockito.doAnswer(inv -> {
            redisStore.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(valueOps).set(any(), any(), any(Duration.class));
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM), anyList(), any(), any()))
                .thenAnswer(inv -> {
                    List<String> keys = inv.getArgument(1);
                    String expected = String.valueOf((Object) inv.getArgument(2));
                    String cur = redisStore.get(keys.get(0));
                    if (expected.equals(cur) || ("PROCESSING:" + expected).equals(cur)) {
                        redisStore.put(keys.get(0), "PROCESSING:" + expected);
                        return List.of(1L, 0L);
                    }
                    return List.of(0L, 0L);
                });
        when(luaExecutor.parse(any())).thenAnswer(inv -> {
            List<?> raw = inv.getArgument(0);
            return new long[]{((Number) raw.get(0)).longValue(), ((Number) raw.get(1)).longValue()};
        });

        orderService.createSeckillOrder(sampleMessage("ORD-1", 2001L, 1001L));
        orderService.createSeckillOrder(sampleMessage("ORD-2", 2001L, 1001L));

        assertTrue(dbOrders.containsKey("ORD-2"),
                "已取消订单 ORD-1 的延迟重投不得覆盖同用户新订单 ORD-2 的凭证，导致 ORD-2 被拒单并永久泄漏库存");
    }

    @Test
    void payUsesLocalChannelForTheAuthenticatedOwner() {
        orderService.pay("ORD-PAY", 1001L);
        verify(payments).pay("ORD-PAY", 1001L);
    }

    @Test
    void payConfirmedDelegatesAndRejectsBlankOrNullArguments() {
        var confirmed = new ConfirmedPayment(new BigDecimal("12.30"), 501L);
        orderService.payConfirmed("ORD-PAY-C", 1001L, confirmed);
        verify(payments).payConfirmed("ORD-PAY-C", 1001L, confirmed);
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> orderService.payConfirmed(" ", 1001L, confirmed)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> orderService.payConfirmed("ORD-PAY-C", 1001L, null)).getCode());
    }

    @Test
    void applyCoupon_shouldLockCrossCheckAndBindOrder() {
        var txActive = new java.util.concurrent.atomic.AtomicBoolean(false);
        var events = new java.util.ArrayList<String>();
        doAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            txActive.set(true);
            events.add("tx-begin");
            try {
                return cb.doInTransaction(mock(TransactionStatus.class));
            } finally {
                txActive.set(false);
                events.add("tx-end");
            }
        }).when(transactionTemplate).execute(any());
        SeckillOrder initial = sampleOrder("ORD-10", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-10", 1001L)).thenAnswer(inv -> {
            events.add("findOwned:" + txActive.get());
            return initial;
        });
        when(payments.hasCharge(1001L, "ORD-10")).thenAnswer(inv -> {
            events.add("hasCharge:" + txActive.get());
            return false;
        });
        CouponLockResult lockResult = discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class))).thenAnswer(inv -> {
            events.add("feign-lock:" + txActive.get());
            return R.ok(lockResult);
        });
        when(orderMapper.lockConfirmedOrder("ORD-10", 1001L)).thenAnswer(inv -> {
            events.add("lockOrder:" + txActive.get());
            return lockedOrder(initial, true);
        });
        when(orderMapper.applyCoupon(
                "ORD-10", 1001L, 501L, new BigDecimal("200.00"), new BigDecimal("5799.00")))
                .thenAnswer(inv -> {
                    events.add("applySql:" + txActive.get());
                    return 1;
                });

        SeckillOrder result = orderService.applyCoupon("ORD-10", 1001L, 501L);
        assertEquals(501L, result.getCouponId());
        assertEquals(new BigDecimal("200.00"), result.getDiscountAmount());
        assertEquals(new BigDecimal("5799.00"), result.getPayAmount());
        assertEquals(List.of(
                "findOwned:false",
                "hasCharge:false",
                "feign-lock:false",
                "tx-begin",
                "lockOrder:true",
                "hasCharge:true",
                "applySql:true",
                "tx-end"), events);
    }

    @Test
    void groupedLocksNeverSeeAnUnownedClosedChargedOrAlreadyBoundOrder() {
        orderService.configureOptimizations(new MockEnvironment().withProperty("mall.order.coupon.grouped-lock", "true"), null);
        var wrong = sampleOrder("wrong", 10L, 999L);
        var closed = sampleOrder("closed", 10L, 1001L);
        closed.setStatus(2);
        var charged = sampleOrder("charged", 10L, 1001L);
        var bound = sampleOrder("bound", 10L, 1001L);
        bound.setCouponId(701L);
        for (var row : List.of(wrong, closed, charged, bound)) {
            when(orderMapper.findOwned(row.getOrderId(), 1001L)).thenReturn(row);
        }
        when(payments.hasCharge(1001L, "charged")).thenReturn(true);
        for (String key : List.of("wrong", "closed", "charged")) {
            assertThrows(BizException.class, () -> orderService.applyCoupon(key, 1001L, 701L));
        }
        assertSame(bound, orderService.applyCoupon("bound", 1001L, 701L));
        assertThrows(BizException.class, () -> orderService.applyCoupon("bound", 1001L, 702L));
        verifyNoInteractions(couponFeignClient);
    }

    @ParameterizedTest
    @ValueSource(strings = {"unknown", "price", "charged"})
    void groupedLockKeepsLocalValidationCompensationAndReplayPerBuyer(String scenario) throws Exception {
        var env = new MockEnvironment().withProperty("mall.order.coupon.grouped-lock", "true");
        orderService.configureOptimizations(env, null);
        var locks = new GroupedCouponLocks(couponFeignClient, env, null, 5000);
        ReflectionTestUtils.setField(orderService, "groupedCouponLocks", locks);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(3);
        var discount = new BigDecimal("200.00");
        var due = new BigDecimal("5799.00");
        var blocker = sampleOrder("leader", 10, 1000);
        var healthy = sampleOrder("healthy", 10, 1001);
        var other = sampleOrder("other", 10, 1002);
        for (var order : List.of(blocker, healthy, other)) {
            when(orderMapper.findOwned(order.getOrderId(), order.getUserId())).thenReturn(order);
            when(orderMapper.lockConfirmedOrder(order.getOrderId(), order.getUserId())).thenReturn(lockedOrder(order, true));
        }
        when(orderMapper.applyCoupon("leader", 1000L, 700L, discount, due)).thenReturn(1);
        when(orderMapper.applyCoupon("healthy", 1001L, 701L, discount, due)).thenReturn(1);
        when(payments.hasCharge(1002L, "other")).thenReturn(false, scenario.equals("charged"));
        when(couponFeignClient.lockCoupon(any())).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(release.await(7, TimeUnit.SECONDS));
            return R.ok(discountLockResult(700L, discount, due));
        });
        var left = new Entry(1001L, "healthy", 701L, discountLockResult(701L, discount, due));
        var right = new Entry(1002L, "other", 702L,
                discountLockResult(702L, discount, scenario.equals("price") ? BigDecimal.ZERO : due));
        when(couponFeignClient.lockCouponBatch(any())).thenReturn(new CouponLockBatchReply(0, CouponLockBatchResult.locked(
                scenario.equals("unknown") ? List.of(right, right) : List.of(right, left))));
        try {
            var initial = pool.submit(() -> orderService.applyCoupon("leader", 1000L, 700L));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            var accepted = pool.submit(() -> orderService.applyCoupon("healthy", 1001L, 701L));
            var rejected = pool.submit(() -> orderService.applyCoupon("other", 1002L, 702L));
            await().pollInterval(2, TimeUnit.MILLISECONDS).atMost(3, TimeUnit.SECONDS).until(() -> locks.queued() == 2);
            release.countDown();
            assertEquals(700L, initial.get(3, TimeUnit.SECONDS).getCouponId());
            if (scenario.equals("unknown")) {
                expectBindFailure(accepted, ResultCode.SYSTEM_ERROR);
                expectBindFailure(rejected, ResultCode.SYSTEM_ERROR);
                verify(orderMapper, never()).lockConfirmedOrder("healthy", 1001L);
                verify(orderMapper, never()).lockConfirmedOrder("other", 1002L);
            } else {
                assertEquals(due, accepted.get(3, TimeUnit.SECONDS).getPayAmount());
                assertSame(healthy, orderService.applyCoupon("healthy", 1001L, 701L));
                expectBindFailure(rejected, scenario.equals("charged") ? ResultCode.ORDER_STATUS_INVALID : ResultCode.ORDER_AMOUNT_MISMATCH);
                verify(orderMapper).applyCoupon("healthy", 1001L, 701L, discount, due);
            }
            verify(couponFeignClient).lockCoupon(any());
            verify(couponFeignClient).lockCouponBatch(any());
            if (scenario.equals("charged")) {
                verify(couponFeignClient).unlockCoupon(argThat(item -> "other".equals(item.getOrderId())
                        && item.getUserId() == 1002L && item.getUserCouponId() == 702L));
            } else {
                verify(couponFeignClient, never()).unlockCoupon(any());
            }
            assertNull(other.getCouponId());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void expectBindFailure(Future<SeckillOrder> result, ResultCode code) {
        var error = assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
        assertEquals(code.getCode(), ((BizException) error.getCause()).getCode());
    }

    @Test
    void applyCoupon_shouldReplayIdempotentlyOrRejectDifferentCoupon() {
        SeckillOrder already = sampleOrder("ORD-11", 2001L, 1001L);
        already.setCouponId(501L);
        when(orderMapper.findOwned("ORD-11", 1001L)).thenReturn(already);
        when(payments.hasCharge(1001L, "ORD-11")).thenReturn(true);

        SeckillOrder replayed = orderService.applyCoupon("ORD-11", 1001L, 501L);
        assertEquals(501L, replayed.getCouponId());
        verify(couponFeignClient, never()).lockCoupon(any());
        verify(payments, never()).hasCharge(1001L, "ORD-11");

        BizException conflict = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-11", 1001L, 502L));
        assertEquals(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(), conflict.getCode());
    }

    @Test
    void applyCoupon_shouldRejectBeforeFeignWhenChannelChargeAlreadyExists() {
        SeckillOrder order = sampleOrder("ORD-CHARGED", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-CHARGED", 1001L)).thenReturn(order);
        when(payments.hasCharge(1001L, "ORD-CHARGED")).thenReturn(true);

        BizException ex = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-CHARGED", 1001L, 501L));
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(), ex.getCode());
        verifyNoInteractions(couponFeignClient);
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
    }

    @Test
    void applyCoupon_shouldFailFastInsideAnActiveOuterTransaction() {
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThrows(IllegalStateException.class, () -> orderService.applyCoupon("ORD-OUTER-TX", 1001L, 501L));
        } finally {
            TransactionSynchronizationManager.clear();
        }
        verifyNoInteractions(orderMapper, payments, couponFeignClient);
    }

    @Test
    void applyCoupon_shouldUnlockOutsideTransactionWhenChargeArrivesDuringFeign() {
        var txActive = new java.util.concurrent.atomic.AtomicBoolean(false);
        var events = new java.util.ArrayList<String>();
        doAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            txActive.set(true);
            events.add("tx-begin");
            try {
                return cb.doInTransaction(mock(TransactionStatus.class));
            } finally {
                txActive.set(false);
                events.add("tx-end");
            }
        }).when(transactionTemplate).execute(any());
        SeckillOrder initial = sampleOrder("ORD-RACE", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-RACE", 1001L)).thenReturn(initial);
        when(payments.hasCharge(1001L, "ORD-RACE")).thenAnswer(inv -> {
            boolean active = txActive.get();
            events.add("hasCharge:" + active);
            return active;
        });
        CouponLockResult valid = discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class))).thenAnswer(inv -> {
            events.add("feign-lock:" + txActive.get());
            return R.ok(valid);
        });
        when(couponFeignClient.unlockCoupon(any(CouponUnlockRequest.class))).thenAnswer(inv -> {
            events.add("feign-unlock:" + txActive.get());
            return R.ok();
        });
        when(orderMapper.lockConfirmedOrder("ORD-RACE", 1001L)).thenAnswer(inv -> {
            events.add("lockOrder:" + txActive.get());
            return lockedOrder(initial, true);
        });

        BizException ex = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-RACE", 1001L, 501L));
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(), ex.getCode());
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
        assertEquals(List.of(
                "hasCharge:false",
                "feign-lock:false",
                "tx-begin",
                "lockOrder:true",
                "hasCharge:true",
                "tx-end",
                "feign-unlock:false"), events);
    }

    @Test
    void applyCoupon_rejectsMissingOrForeignLockIdentityEvenWithMatchingPrice() {
        for (Long returnedId : new Long[]{502L, null}) {
            String orderId = "ORD-IDENTITY-" + returnedId;
            SeckillOrder order = sampleOrder(orderId, 2001L, 1001L);
            when(orderMapper.findOwned(orderId, 1001L)).thenReturn(order);
            when(orderMapper.lockConfirmedOrder(orderId, 1001L)).thenReturn(lockedOrder(order, true));
            CouponLockResult response = discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"));
            response.setUserCouponId(returnedId);
            when(couponFeignClient.lockCoupon(any(CouponLockRequest.class))).thenReturn(R.ok(response));
            when(orderMapper.applyCoupon(any(), any(), any(), any(), any())).thenReturn(1);

            BizException failure = assertThrows(BizException.class,
                    () -> orderService.applyCoupon(orderId, 1001L, 501L));
            assertEquals(ResultCode.SYSTEM_ERROR.getCode(), failure.getCode());
        }
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
        verify(couponFeignClient, never()).unlockCoupon(any());
    }

    @Test
    void applyCoupon_shouldPreservePaidOrderCouponOnSameCouponRaceWithoutUnlock() {
        SeckillOrder initial = sampleOrder("ORD-PAID-RACE", 2001L, 1001L);
        SeckillOrder paidWithSameCoupon = sampleOrder("ORD-PAID-RACE", 2001L, 1001L);
        paidWithSameCoupon.setStatus(1);
        paidWithSameCoupon.setCouponId(501L);
        paidWithSameCoupon.setDiscountAmount(new BigDecimal("200.00"));
        paidWithSameCoupon.setPayAmount(new BigDecimal("5799.00"));

        when(orderMapper.findOwned("ORD-PAID-RACE", 1001L)).thenReturn(initial, paidWithSameCoupon);
        when(orderMapper.lockConfirmedOrder("ORD-PAID-RACE", 1001L))
                .thenReturn(lockedOrder(paidWithSameCoupon, false));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class)))
                .thenReturn(R.ok(discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"))));

        SeckillOrder result = orderService.applyCoupon("ORD-PAID-RACE", 1001L, 501L);
        assertEquals(1, result.getStatus());
        assertEquals(501L, result.getCouponId());
        assertEquals(new BigDecimal("5799.00"), result.getPayAmount());
        verify(couponFeignClient, never()).unlockCoupon(any());
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
    }

    @Test
    void applyCoupon_missingSameCouponReplayCannotInventAPriceOrUnlock() {
        String orderId = "ORD-LOST-READ";
        SeckillOrder initial = sampleOrder(orderId, 2001L, 1001L);
        SeckillOrder current = sampleOrder(orderId, 2001L, 1001L);
        current.setCouponId(501L);
        current.setPayAmount(new BigDecimal("5799.00"));
        when(orderMapper.findOwned(orderId, 1001L)).thenReturn(initial, (SeckillOrder) null);
        when(orderMapper.lockConfirmedOrder(orderId, 1001L)).thenReturn(lockedOrder(current, true));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class)))
                .thenReturn(R.ok(discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"))));

        BizException failure = assertThrows(BizException.class,
                () -> orderService.applyCoupon(orderId, 1001L, 501L));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), failure.getCode());
        verify(couponFeignClient, never()).unlockCoupon(any());
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
    }

    @Test
    void applyCoupon_pricingConflictPreservesCurrentAndInFlightSameCouponBindings() {
        for (String scenario : List.of("open", "bound", "paid")) {
            String orderId = "ORD-LATE-" + scenario;
            SeckillOrder initial = sampleOrder(orderId, 2001L, 1001L);
            SeckillOrder current = sampleOrder(orderId, 2001L, 1001L);
            if (!"open".equals(scenario)) {
                current.setCouponId(501L);
            }
            if ("paid".equals(scenario)) {
                current.setStatus(1);
            }
            when(orderMapper.findOwned(orderId, 1001L)).thenReturn(initial, current);
            when(orderMapper.lockConfirmedOrder(orderId, 1001L))
                    .thenReturn(lockedOrder(current, !"paid".equals(scenario)));
            when(couponFeignClient.lockCoupon(any(CouponLockRequest.class)))
                    .thenReturn(R.ok(discountLockResult(501L, new BigDecimal("500.00"), new BigDecimal("5499.00"))));

            BizException failure = assertThrows(BizException.class,
                    () -> orderService.applyCoupon(orderId, 1001L, 501L));
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(), failure.getCode());
        }
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
        verify(couponFeignClient, never()).unlockCoupon(any());
    }

    @Test
    void applyCoupon_shouldCompensateUnlockOnPricingMismatchOrCasConflict() {
        SeckillOrder initial = sampleOrder("ORD-12", 2001L, 1001L);
        SeckillOrder raced = sampleOrder("ORD-12", 2001L, 1001L);
        raced.setCouponId(999L);
        when(orderMapper.findOwned("ORD-12", 1001L)).thenReturn(initial);
        when(orderMapper.lockConfirmedOrder("ORD-12", 1001L)).thenReturn(lockedOrder(raced, true));

        CouponLockResult mismatched = discountLockResult(501L, new BigDecimal("500.00"), new BigDecimal("5499.00"));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class))).thenReturn(R.ok(mismatched));

        BizException mismatchEx = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-12", 1001L, 501L));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(), mismatchEx.getCode());
        verify(couponFeignClient).unlockCoupon(any(CouponUnlockRequest.class));

        CouponLockResult valid = discountLockResult(501L, new BigDecimal("200.00"), new BigDecimal("5799.00"));
        when(couponFeignClient.lockCoupon(any(CouponLockRequest.class))).thenReturn(R.ok(valid));

        BizException raceEx = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-12", 1001L, 501L));
        assertEquals(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(), raceEx.getCode());
        verify(couponFeignClient, times(2)).unlockCoupon(any(CouponUnlockRequest.class));
        verify(orderMapper, never()).applyCoupon(any(), any(), any(), any(), any());
    }

    @Test
    void applyCoupon_shouldPropagateCouponErrorAndFailClosedOnUnavailable() {
        SeckillOrder order = sampleOrder("ORD-13", 2001L, 1001L);
        when(orderMapper.findOwned("ORD-13", 1001L)).thenReturn(order);
        when(couponFeignClient.lockCoupon(any()))
                .thenReturn(R.fail(ResultCode.COUPON_THRESHOLD_NOT_MET.getCode(), "未满足使用门槛"));

        BizException bizEx = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-13", 1001L, 501L));
        assertEquals(ResultCode.COUPON_THRESHOLD_NOT_MET.getCode(), bizEx.getCode());

        when(couponFeignClient.lockCoupon(any())).thenThrow(new RuntimeException("connection refused"));
        BizException sysEx = assertThrows(BizException.class,
                () -> orderService.applyCoupon("ORD-13", 1001L, 501L));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), sysEx.getCode());
    }

    @Test
    void queryByOrderIdReturnsProductDiscountAndRestorationState() {
        SeckillOrder order = sampleOrder("ORD-Q", 2001L, 1001L);
        order.setStatus(2);
        order.setStockRestored(1);
        order.setCouponId(701L);
        order.setDiscountAmount(new BigDecimal("200.00"));
        order.setPayAmount(new BigDecimal("5799.00"));
        when(orderMapper.selectById("ORD-Q")).thenReturn(order);

        OrderQueryResult res = orderService.queryByOrderId("ORD-Q", null);
        assertEquals(1, res.getStockRestored());
        assertEquals("SKU-2026-001", res.getProductCode());
        assertEquals(701L, res.getCouponId());
        assertEquals(new BigDecimal("200.00"), res.getDiscountAmount());
        assertEquals(new BigDecimal("5799.00"), res.getPayAmount());
        assertNull(orderService.queryByOrderId("ORD-Q", 1002L));
        when(orderMapper.readOwnedResult("ORD-Q", 1001L)).thenReturn(res);
        assertEquals(701L, orderService.queryByOrderId("ORD-Q", 1001L).getCouponId());
        when(orderMapper.readOwnedResult("ORD-Q", 1002L)).thenReturn(res);
        assertNull(orderService.queryByOrderId("ORD-Q", 1002L));
        when(orderMapper.readReceiptResult(2001L, 1001L, "other")).thenReturn(res);
        assertNull(orderService.queryResult(2001L, 1001L, "other"));
        verify(orderMapper, never()).findOwned("ORD-Q", 1001L);
    }

    private CouponLockResult discountLockResult(long couponId, BigDecimal discount, BigDecimal pay) {
        CouponLockResult res = new CouponLockResult();
        res.setUserCouponId(couponId);
        res.setDiscountAmount(discount);
        res.setPayAmount(pay);
        res.setType(CouponPricing.TYPE_DISCOUNT);
        res.setDiscountValue(new BigDecimal("0.90"));
        res.setMaxDiscountAmount(new BigDecimal("200.00"));
        res.setThreshold(BigDecimal.ZERO);
        res.setTarget(CouponPricing.TARGET_ALL);
        return res;
    }

    private SeckillOrderMessage trackedMessage(String orderId, long activityId, long userId) {
        SeckillOrderMessage message = sampleMessage(orderId, activityId, userId);
        message.setReservationTracked(true);
        return message;
    }

    private SeckillOrderMessage sampleMessage(String orderId, long activityId, long userId) {
        SeckillOrderMessage m = new SeckillOrderMessage();
        m.setOrderId(orderId);
        m.setActivityId(activityId);
        m.setUserId(userId);
        m.setProductCode("SKU-2026-001");
        m.setProductName("iPhone");
        m.setSeckillPrice(new BigDecimal("5999.00"));
        m.setQuantity(1);
        m.setStockBucket(3);
        m.setCreateTime(LocalDateTime.now());
        return m;
    }

    private SeckillOrderMapper.LockedConfirmedOrder lockedOrder(SeckillOrder order, boolean payable) {
        return new SeckillOrderMapper.LockedConfirmedOrder(
                order.getOrderId(), order.getUserId(), order.getStatus(), order.getCouponId(),
                order.getTotalAmount(), order.getPayAmount(), order.getPayTime(), payable);
    }

    private SeckillOrder sampleOrder(String orderId, long activityId, long userId) {
        SeckillOrder o = new SeckillOrder();
        o.setOrderId(orderId);
        o.setActivityId(activityId);
        o.setUserId(userId);
        o.setProductCode("SKU-2026-001");
        o.setStatus(0);
        o.setStockBucket(3);
        o.setQuantity(1);
        o.setTotalAmount(new BigDecimal("5999.00"));
        o.setDiscountAmount(BigDecimal.ZERO);
        o.setPayAmount(new BigDecimal("5999.00"));
        return o;
    }
}
