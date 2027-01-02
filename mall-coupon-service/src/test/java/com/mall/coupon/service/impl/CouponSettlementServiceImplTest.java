package com.mall.coupon.service.impl;

import com.mall.common.message.RefundCouponBinding;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.exception.RefundOrderConflict;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponSettlementServiceImplTest {

    private CouponSettlementMapper settlementMapper;
    private UserCouponMapper userCouponMapper;
    private IdGenerator idGenerator;
    private TransactionTemplate transactionTemplate;
    private OrderFeignClient orderFeignClient;
    private UserCouponCacheService userCouponCacheService;
    private CouponSettlementServiceImpl service;

    @BeforeEach
    void setUp() {
        settlementMapper = mock(CouponSettlementMapper.class);
        userCouponMapper = mock(UserCouponMapper.class);
        idGenerator = mock(IdGenerator.class);
        transactionTemplate = mock(TransactionTemplate.class);
        var manager = mock(PlatformTransactionManager.class);
        when(transactionTemplate.getTransactionManager()).thenReturn(manager);
        when(manager.getTransaction(any())).thenAnswer(inv -> mock(TransactionStatus.class));
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(mock(TransactionStatus.class));
        });
        doAnswer(inv -> {
            Consumer<TransactionStatus> cb = inv.getArgument(0);
            cb.accept(mock(TransactionStatus.class));
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());
        orderFeignClient = mock(OrderFeignClient.class);
        userCouponCacheService = mock(UserCouponCacheService.class);
        service = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator,
                transactionTemplate, orderFeignClient, userCouponCacheService);
    }

    @Test
    void rejectsOtherMerchantDespiteMatchingSkuAndRefundCannotCreditDifferentIssuer() {
        UserCoupon coupon = unusedDiscountCoupon(501L, 1001L);
        coupon.setMerchantId(8L);
        var input = lockRequest(1001, "one", 501, BigDecimal.TEN);
        input.setMerchantId(9L);
        when(userCouponMapper.selectForLock(eq(501L), eq(1001L), any())).thenReturn(coupon);
        assertEquals(ResultCode.COUPON_MERCHANT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(input)).getCode());
        var original = settlement(7, 1001, "one", 501, CouponEnums.SETTLEMENT_SETTLED);
        original.setIssuerMerchantId(8L);
        original.setOrderMerchantId(9L);
        when(settlementMapper.lockForRefund(1001, "one")).thenReturn(List.of(original));
        assertThrows(BizException.class, () -> service.refundPaidOrder(1001, "one", "refund", RefundCouponBinding.bound(501L)));
        verify(settlementMapper, never()).refund(7, 1001, "refund");
        original.setOrderMerchantId(8L);
        coupon.setStatus(CouponEnums.COUPON_USED);
        coupon.setOrderId("one");
        when(userCouponMapper.lockWalletsForRefund(1001, "one", 501L)).thenReturn(List.of(coupon));
        when(settlementMapper.refund(7, 1001, "refund")).thenReturn(1);
        when(userCouponMapper.returnAfterRefund(501, 1001, "one", 8L)).thenReturn(1);
        service.refundPaidOrder(1001, "one", "refund", RefundCouponBinding.bound(501L));
        original.setStatus(CouponEnums.SETTLEMENT_REFUNDED);
        original.setRefundId("refund");
        coupon.setOrderId("different-order");
        service.refundPaidOrder(1001, "one", "refund", RefundCouponBinding.bound(501L));
        verify(userCouponMapper).returnAfterRefund(501, 1001, "one", 8L);
        verify(userCouponCacheService, times(2)).evictRefundWallet(1001L);
        assertThrows(BizException.class, () -> service.refundPaidOrder(1001, "one", "other-refund", RefundCouponBinding.bound(501L)));
    }

    @Test
    void allowsCancelledHistoryWhenNoCouponWasBound() {
        var cancelled = settlement(8, 1001, "cancelled", 505, CouponEnums.SETTLEMENT_CANCELLED);
        when(settlementMapper.lockForRefund(1001L, "cancelled")).thenReturn(List.of(cancelled));
        service.refundPaidOrder(1001L, "cancelled", "cancelled", RefundCouponBinding.unbound());
        service.refundPaidOrder(1001L, "cancelled", "cancelled", RefundCouponBinding.unspecified());
        verify(userCouponCacheService, times(2)).evictRefundWallet(1001L);
        verify(userCouponMapper, never()).returnAfterRefund(anyLong(), anyLong(), eq("cancelled"), any());
    }

    @Test
    void rejectsOrphanedWalletsAndMissingOrCancelledBoundSettlements() {
        var wallet = unusedDiscountCoupon(501L, 1001L);
        wallet.setStatus(CouponEnums.COUPON_USED);
        wallet.setOrderId("missing");
        when(userCouponMapper.lockWalletsForRefund(1001L, "missing", null)).thenReturn(List.of(wallet));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "missing", "missing", RefundCouponBinding.unbound()));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "missing", "missing", RefundCouponBinding.unspecified()));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "missing", "missing", RefundCouponBinding.bound(501L)));
        var cancelled = settlement(8, 1001, "missing", 501, CouponEnums.SETTLEMENT_CANCELLED);
        when(settlementMapper.lockForRefund(1001L, "missing")).thenReturn(List.of(cancelled));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "missing", "missing", RefundCouponBinding.bound(501L)));
        verify(userCouponCacheService, never()).evictRefundWallet(1001L);
        verify(userCouponMapper, never()).returnAfterRefund(anyLong(), anyLong(), eq("missing"), any());
    }

    @Test
    void rejectsEventBindingThatContradictsOneActiveSettlement() {
        var active = settlement(9, 1001, "active", 501, CouponEnums.SETTLEMENT_SETTLED);
        when(settlementMapper.lockForRefund(1001L, "active")).thenReturn(List.of(active));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "active", "active", RefundCouponBinding.unbound()));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "active", "active", RefundCouponBinding.bound(502L)));
        verify(settlementMapper, never()).refund(9, 1001, "active");
        verify(userCouponCacheService, never()).evictRefundWallet(1001L);
    }

    @Test
    void ambiguousOriginalOrRefundedWalletStillBoundNeverWrites() {
        var first = settlement(21, 1001, "conflict", 501, CouponEnums.SETTLEMENT_SETTLED);
        var second = settlement(22, 1001, "conflict", 502, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.lockForRefund(1001L, "conflict")).thenReturn(List.of(first, second));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "conflict", "refund", RefundCouponBinding.unspecified()));
        first.setOrderId("CONFLICT");
        when(settlementMapper.lockForRefund(1001L, "conflict")).thenReturn(List.of(first));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "conflict", "refund", RefundCouponBinding.unspecified()));
        first.setOrderId("conflict");
        first.setStatus(CouponEnums.SETTLEMENT_REFUNDED);
        first.setRefundId("refund");
        var wallet = unusedDiscountCoupon(501L, 1001L);
        wallet.setStatus(CouponEnums.COUPON_USED);
        wallet.setOrderId("conflict");
        when(settlementMapper.lockForRefund(1001L, "conflict")).thenReturn(List.of(first));
        when(userCouponMapper.lockWalletsForRefund(1001L, "conflict", 501L)).thenReturn(List.of(wallet));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "conflict", "refund", RefundCouponBinding.unspecified()));
        wallet.setOrderId("reused");
        when(userCouponMapper.lockWalletsForRefund(1001L, "conflict", 501L))
                .thenReturn(List.of(wallet, unusedDiscountCoupon(502L, 1001L)));
        assertThrows(RefundOrderConflict.class, () -> service.refundPaidOrder(1001L, "conflict", "refund", RefundCouponBinding.unspecified()));
        verify(settlementMapper, never()).refund(21, 1001, "refund");
        verify(userCouponMapper, never()).returnAfterRefund(501L, 1001L, "conflict", null);
    }

    @Test
    void batchSettlementCommitsInOneTxAndSkipsRefundedEviction() {
        var m1 = new OrderPaidMessage();
        m1.setOrderId("ord-b1");
        m1.setUserId(2001L);
        m1.setCouponId(601L);
        var m2 = new OrderPaidMessage();
        m2.setOrderId("ord-b2");
        m2.setUserId(2002L);
        m2.setCouponId(602L);
        var m3 = new OrderPaidMessage();
        m3.setOrderId("ord-b3");
        m3.setUserId(2003L);
        m3.setCouponId(603L);
        var s1 = settlement(801L, 2001L, "ord-b1", 601L, CouponEnums.SETTLEMENT_LOCKED);
        var s2 = settlement(802L, 2002L, "ord-b2", 602L, CouponEnums.SETTLEMENT_LOCKED);
        var s3 = settlement(803L, 2003L, "ord-b3", 603L, CouponEnums.SETTLEMENT_REFUNDED);
        when(settlementMapper.selectByOrdersAndCoupons(eq(List.of(2001L, 2002L, 2003L)), any())).thenReturn(List.of(s1, s2, s3));
        when(settlementMapper.advanceBatchToSettled(eq(List.of(2001L, 2002L)), eq(List.of(s1, s2)))).thenReturn(2);
        when(userCouponMapper.settleLockedCouponBatch(eq(List.of(2001L, 2002L)), eq(List.of(s1, s2)))).thenReturn(2);
        service.settleBatchByOrders(List.of(m1, m2, m3));
        verify(settlementMapper).advanceBatchToSettled(List.of(2001L, 2002L), List.of(s1, s2));
        verify(userCouponMapper).settleLockedCouponBatch(List.of(2001L, 2002L), List.of(s1, s2));
        verify(userCouponCacheService).evictUnusedCouponsBatch(List.of(2001L, 2002L));
    }

    @Test
    void latePaymentDoesNotHideTheReturnedWalletCoupon() {
        when(settlementMapper.selectByOrderAndCoupon(1001L, "refund", 501L))
                .thenReturn(settlement(7021L, 1001L, "refund", 501L, CouponEnums.SETTLEMENT_REFUNDED));
        service.settleByOrder("refund", 1001L, 501L);
        verify(settlementMapper, never()).advanceToSettled(7021L, 1001L);
        verify(userCouponCacheService, never()).evictUnusedCoupons(1001L);
    }

    @Test
    void lockCoupon_shouldInsertSettlementAndLockCouponWithCappedDiscount() {
        UserCoupon coupon = unusedDiscountCoupon(501L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-1", 501L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(501L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(7001L);
        when(userCouponMapper.lockCoupon(eq(501L), eq(1001L), eq("ORD-1"), any())).thenReturn(1);

        CouponLockRequest req = lockRequest(1001L, "ORD-1", 501L, new BigDecimal("5999.00"));
        CouponLockResult result = service.lockCoupon(req);

        assertEquals(new BigDecimal("200.00"), result.getDiscountAmount());
        assertEquals(new BigDecimal("5799.00"), result.getPayAmount());

        ArgumentCaptor<CouponSettlement> captor = ArgumentCaptor.forClass(CouponSettlement.class);
        verify(settlementMapper).insert(captor.capture());
        assertEquals(7001L, captor.getValue().getId());
        assertEquals(CouponEnums.SETTLEMENT_LOCKED, captor.getValue().getStatus());
        assertEquals(new BigDecimal("200.00"), captor.getValue().getDiscountAmount());
        verify(userCouponMapper, never()).expireUnusedCoupon(any(), any(), any());
    }

    @Test
    void lockCoupon_shouldReplayWhenAlreadyLockedAndHandleDuplicateKey() {
        UserCoupon coupon = unusedDiscountCoupon(502L, 1001L);
        CouponSettlement locked = settlement(7002L, 1001L, "ORD-2", 502L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-2", 502L)).thenReturn(locked);
        when(userCouponMapper.selectByIdAndUser(502L, 1001L)).thenReturn(coupon);

        CouponLockResult replayed = service.lockCoupon(lockRequest(1001L, "ORD-2", 502L, new BigDecimal("5999.00")));
        assertEquals(new BigDecimal("200.00"), replayed.getDiscountAmount());
        verify(settlementMapper, never()).insert(any(CouponSettlement.class));

        CouponSettlement cancelled = settlement(7003L, 1001L, "ORD-3", 503L, CouponEnums.SETTLEMENT_CANCELLED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-3", 503L)).thenReturn(cancelled);
        BizException conflict = assertThrows(BizException.class,
                () -> service.lockCoupon(lockRequest(1001L, "ORD-3", 503L, new BigDecimal("5999.00"))));
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(), conflict.getCode());

        UserCoupon coupon4 = unusedDiscountCoupon(504L, 1001L);
        CouponSettlement raceWinner = settlement(7004L, 1001L, "ORD-4", 504L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-4", 504L)).thenReturn(null, raceWinner);
        when(userCouponMapper.selectForLock(eq(504L), eq(1001L), any())).thenReturn(coupon4);
        when(userCouponMapper.selectByIdAndUser(504L, 1001L)).thenReturn(coupon4);
        when(idGenerator.nextId()).thenReturn(7004L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));

        CouponLockResult raced = service.lockCoupon(lockRequest(1001L, "ORD-4", 504L, new BigDecimal("5999.00")));
        assertEquals(new BigDecimal("200.00"), raced.getDiscountAmount());
    }

    @Test
    void lockCoupon_shouldRejectNotOwnedExpiredOrLockedCoupon() {
        when(userCouponMapper.selectForLock(eq(601L), eq(1001L), any())).thenReturn(null);
        UserCoupon other = unusedDiscountCoupon(601L, 2002L);
        when(userCouponMapper.selectById(601L)).thenReturn(other);
        BizException notOwned = assertThrows(BizException.class,
                () -> service.lockCoupon(lockRequest(1001L, "ORD-X", 601L, new BigDecimal("100.00"))));
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(), notOwned.getCode());

        UserCoupon expired = unusedDiscountCoupon(602L, 1001L);
        expired.setDeadlineReached(true);
        when(userCouponMapper.selectForLock(eq(602L), eq(1001L), any())).thenReturn(expired);
        when(userCouponMapper.expireUnusedCoupon(eq(602L), eq(1001L), any())).thenReturn(1);
        BizException expiredEx = assertThrows(BizException.class,
                () -> service.lockCoupon(lockRequest(1001L, "ORD-Y", 602L, new BigDecimal("100.00"))));
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(), expiredEx.getCode());

        UserCoupon locked = unusedDiscountCoupon(603L, 1001L);
        locked.setStatus(CouponEnums.COUPON_LOCKED);
        when(userCouponMapper.selectForLock(eq(603L), eq(1001L), any())).thenReturn(locked);
        BizException lockedEx = assertThrows(BizException.class,
                () -> service.lockCoupon(lockRequest(1001L, "ORD-Z", 603L, new BigDecimal("100.00"))));
        assertEquals(ResultCode.COUPON_LOCKED.getCode(), lockedEx.getCode());
        verify(userCouponMapper).expireUnusedCoupon(eq(602L), eq(1001L), any());
        verify(userCouponCacheService).evictUnusedCoupons(1001L);
        verify(settlementMapper, never()).insert(any(CouponSettlement.class));
    }

    @Test
    void settleByOrder_shouldMatchExactCouponIdAndHandleConcurrentRepeatableReadIdempotently() {
        CouponSettlement c2 = settlement(7102L, 1001L, "ORD-SET", 510L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-SET", 510L)).thenReturn(c2);
        when(settlementMapper.advanceToSettled(7102L, 1001L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(510L, 1001L, "ORD-SET")).thenReturn(1);

        service.settleByOrder("ORD-SET", 1001L, null);
        verify(settlementMapper, never()).advanceToSettled(any(), any());

        service.settleByOrder("ORD-SET", 1001L, 510L);
        verify(settlementMapper).advanceToSettled(7102L, 1001L);
        verify(userCouponMapper).settleLockedCoupon(510L, 1001L, "ORD-SET");

        CouponSettlement raceLocked = settlement(7103L, 1001L, "ORD-RACE", 511L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement raceSettled = settlement(7103L, 1001L, "ORD-RACE", 511L, CouponEnums.SETTLEMENT_SETTLED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-RACE", 511L))
                .thenReturn(raceLocked, raceSettled);
        when(settlementMapper.advanceToSettled(7103L, 1001L)).thenReturn(0);

        service.settleByOrder("ORD-RACE", 1001L, 511L);
        verify(userCouponMapper, never()).settleLockedCoupon(511L, 1001L, "ORD-RACE");
    }

    @Test
    void unlockCouponAndUnlockOrRefundByOrder_shouldUnlockAllLockedRowsAvoidBroadcastAndHandleConcurrentCancel() {
        CouponSettlement s = settlement(7200L, 1001L, "ORD-UNL", 520L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement alreadyCancelled = settlement(
                7200L, 1001L, "ORD-UNL", 520L, CouponEnums.SETTLEMENT_CANCELLED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-UNL", 520L))
                .thenReturn(s, alreadyCancelled);
        when(settlementMapper.advanceToCancelled(7200L, 1001L)).thenReturn(0);

        CouponUnlockRequest unlockReq = new CouponUnlockRequest();
        unlockReq.setUserId(1001L);
        unlockReq.setOrderId("ORD-UNL");
        unlockReq.setUserCouponId(520L);
        service.unlockCoupon(unlockReq);
        verify(userCouponMapper, never()).unlockLockedCoupon(520L, 1001L, "ORD-UNL");

        CouponSettlement locked1 = settlement(7201L, 1001L, "ORD-MULTI", 521L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement locked2 = settlement(7202L, 1001L, "ORD-MULTI", 522L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectLockedByOrderAndUser(1001L, "ORD-MULTI")).thenReturn(List.of(locked1, locked2));
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-MULTI", 521L)).thenReturn(locked1);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-MULTI", 522L)).thenReturn(locked2);
        when(settlementMapper.advanceToCancelled(7201L, 1001L)).thenReturn(1);
        when(settlementMapper.advanceToCancelled(7202L, 1001L)).thenReturn(1);
        when(userCouponMapper.unlockLockedCoupon(521L, 1001L, "ORD-MULTI")).thenReturn(1);
        when(userCouponMapper.unlockLockedCoupon(522L, 1001L, "ORD-MULTI")).thenReturn(1);

        when(orderFeignClient.getOrder("ORD-MULTI", 1001L)).thenReturn(R.ok(orderResult("ORD-MULTI", 2, 521L)));
        service.unlockOrRefundByOrder("ORD-MULTI", 1001L);
        verify(userCouponMapper).unlockLockedCoupon(521L, 1001L, "ORD-MULTI");
        verify(userCouponMapper).unlockLockedCoupon(522L, 1001L, "ORD-MULTI");

        when(settlementMapper.selectLockedByOrderAndUser(1001L, "ORD-LEGACY")).thenReturn(List.of());
        when(userCouponMapper.usedOwners(1001L, "ORD-LEGACY")).thenReturn(List.of(1001L));
        when(orderFeignClient.getOrder("ORD-LEGACY", 1001L)).thenReturn(R.ok(orderResult("ORD-LEGACY", 2, 523L)));
        var legacy = unusedDiscountCoupon(523L, 1001L);
        legacy.setStatus(CouponEnums.COUPON_USED);
        legacy.setOrderId("ORD-LEGACY");
        when(userCouponMapper.lockWalletsForRefund(1001L, "ORD-LEGACY", null)).thenReturn(List.of(legacy));
        when(userCouponMapper.releaseCoupon(523L, 1001L, "ORD-LEGACY")).thenReturn(1);
        service.unlockOrRefundByOrder("ORD-LEGACY", 1001L);
        verify(userCouponMapper).releaseCoupon(523L, 1001L, "ORD-LEGACY");
        verify(settlementMapper, never()).selectLockedByOrderId(any());
        verify(userCouponMapper, never()).refundByOrderId(any());
    }

    @Test
    void lateCancellationCannotRestorePaidOrPostingCouponsOrBypassSettlementEvidence() {
        when(userCouponMapper.usedOwners(1001L, "late")).thenReturn(List.of(1001L));
        var foreign = orderResult("late", 2, 9L);
        foreign.setUserId(2002L);
        when(orderFeignClient.getOrder("late", 1001L))
                .thenReturn(R.ok(orderResult("late", 1, 9L)))
                .thenReturn(R.ok(orderResult("late", 3, 9L)))
                .thenReturn(R.ok(foreign))
                .thenReturn(R.ok(orderResult("other", 2, 9L)))
                .thenReturn(R.ok(orderResult("late", 2, 9L)))
                .thenThrow(new IllegalStateException("timeout"));
        when(settlementMapper.lockForRefund(1001L, "late"))
                .thenReturn(List.of(settlement(99L, 1001L, "late", 9L, CouponEnums.SETTLEMENT_SETTLED)));
        for (int i = 0; i < 5; i++) {
            service.unlockOrRefundByOrder("late", 1001L);
        }
        assertThrows(IllegalStateException.class, () -> service.unlockOrRefundByOrder("late", 1001L));
        verify(settlementMapper, times(1)).lockForRefund(1001L, "late");
        verify(userCouponMapper, never()).lockWalletsForRefund(1001L, "late", null);
        verify(userCouponMapper, never()).refundByOrderAndUser(any(), any());
        verify(userCouponMapper, never()).refundByOrderId(any());
        verify(userCouponMapper, never()).releaseCoupon(any(), any(), any());
    }

    @Test
    void delayedCancellationCannotUnlockAnOrderAwaitingPosting() {
        when(settlementMapper.selectLockedByOrderAndUser(1001L, "captured"))
                .thenReturn(List.of(settlement(19L, 1001L, "captured", 17L, CouponEnums.SETTLEMENT_LOCKED)));
        when(orderFeignClient.getOrder("captured", 1001L)).thenReturn(R.ok(orderResult("captured", 3, 17L)));
        service.unlockOrRefundByOrder("captured", 1001L);
        verify(settlementMapper, never()).advanceToCancelled(19L, 1001L);
    }

    @Test
    void overdueCouponStaysLockedUntilMerchantPostingThenSettlesOnce() {
        var locked = settlement(8L, 1001L, "ORD-CAPTURED", 18L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.findExpiredLocked(any(), any(), any(), anyInt())).thenReturn(List.of(locked));
        when(orderFeignClient.getOrder("ORD-CAPTURED", 1001L))
                .thenReturn(R.ok(orderResult("ORD-CAPTURED", 3, 18L)))
                .thenReturn(R.ok(orderResult("ORD-CAPTURED", 1, 18L)));
        assertEquals(0, service.sweepExpiredLocks());
        verify(settlementMapper, never()).selectByOrderAndCoupon(1001L, "ORD-CAPTURED", 18L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CAPTURED", 18L)).thenReturn(locked);
        when(settlementMapper.advanceToSettled(8L, 1001L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(18L, 1001L, "ORD-CAPTURED")).thenReturn(1);
        assertEquals(1, service.sweepExpiredLocks());
        verify(settlementMapper, never()).advanceToCancelled(8L, 1001L);
        verify(userCouponMapper).settleLockedCoupon(18L, 1001L, "ORD-CAPTURED");
    }

    @Test
    void sweepExpiredLocks_shouldReconcileAllOrderStatesSafely() {
        CouponSettlement paidBound = settlement(1L, 1001L, "ORD-P1", 11L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement paidOrphan = settlement(2L, 1001L, "ORD-P2", 12L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement cancelled = settlement(3L, 1001L, "ORD-C1", 13L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement unpaidOther = settlement(4L, 1001L, "ORD-U1", 14L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement unpaidSame = settlement(5L, 1001L, "ORD-U2", 15L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement unpaidNull = settlement(6L, 1001L, "ORD-U3", 16L, CouponEnums.SETTLEMENT_LOCKED);
        CouponSettlement feignDown = settlement(7L, 1001L, "ORD-ERR", 17L, CouponEnums.SETTLEMENT_LOCKED);

        when(settlementMapper.findExpiredLocked(any(), any(), any(), anyInt()))
                .thenReturn(List.of(paidBound, paidOrphan, cancelled, unpaidOther, unpaidSame, unpaidNull, feignDown));

        when(orderFeignClient.getOrder("ORD-P1", 1001L)).thenReturn(R.ok(orderResult("ORD-P1", 1, 11L)));
        when(orderFeignClient.getOrder("ORD-P2", 1001L)).thenReturn(R.ok(orderResult("ORD-P2", 1, null)));
        when(orderFeignClient.getOrder("ORD-C1", 1001L)).thenReturn(R.ok(orderResult("ORD-C1", 2, null)));
        when(orderFeignClient.getOrder("ORD-U1", 1001L)).thenReturn(R.ok(orderResult("ORD-U1", 0, 99L)));
        when(orderFeignClient.getOrder("ORD-U2", 1001L)).thenReturn(R.ok(orderResult("ORD-U2", 0, 15L)));
        when(orderFeignClient.getOrder("ORD-U3", 1001L)).thenReturn(R.ok(orderResult("ORD-U3", 0, null)));
        when(orderFeignClient.getOrder("ORD-ERR", 1001L)).thenThrow(new RuntimeException("timeout"));

        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-P1", 11L)).thenReturn(paidBound);
        when(settlementMapper.advanceToSettled(1L, 1001L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(11L, 1001L, "ORD-P1")).thenReturn(1);

        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-P2", 12L)).thenReturn(paidOrphan);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-C1", 13L)).thenReturn(cancelled);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-U1", 14L)).thenReturn(unpaidOther);
        when(settlementMapper.advanceToCancelled(any(), any())).thenReturn(1);
        when(userCouponMapper.unlockLockedCoupon(any(), any(), any())).thenReturn(1);

        int handled = service.sweepExpiredLocks();
        assertEquals(4, handled);
        verify(settlementMapper).advanceToSettled(1L, 1001L);
        verify(settlementMapper).advanceToCancelled(2L, 1001L);
        verify(settlementMapper).advanceToCancelled(3L, 1001L);
        verify(settlementMapper).advanceToCancelled(4L, 1001L);
        verify(settlementMapper, never()).advanceToCancelled(5L, 1001L);
        verify(settlementMapper, never()).advanceToCancelled(6L, 1001L);
        verify(settlementMapper, never()).advanceToCancelled(7L, 1001L);
    }

    @Test
    void sweepContinuesPastTwentyUnavailablePagesAndRetriesThemAfterWrapping() {
        var lockedAt = LocalDateTime.of(2025, 1, 1, 0, 0);
        List<CouponSettlement> locks = LongStream.rangeClosed(1, 2001).mapToObj(id -> {
            var row = settlement(id, 12L, "ord-" + id, id, CouponEnums.SETTLEMENT_LOCKED);
            row.setLockTime(lockedAt);
            return row;
        }).toList();
        when(settlementMapper.findExpiredLocked(any(), any(), any(), eq(100))).thenAnswer(invocation -> {
            Long lastId = invocation.getArgument(2);
            int start = lastId == null ? 0 : lastId.intValue();
            return locks.subList(start, Math.min(start + 100, locks.size()));
        });
        var tail = locks.get(2000);
        when(orderFeignClient.getOrder("ord-2001", 12L)).thenReturn(R.ok(orderResult("ord-2001", 2, null)));
        when(settlementMapper.selectByOrderAndCoupon(12L, "ord-2001", 2001L)).thenReturn(tail);
        when(settlementMapper.advanceToCancelled(2001L, 12L)).thenReturn(1);
        when(userCouponMapper.unlockLockedCoupon(eq(2001L), eq(12L), eq("ord-2001"))).thenReturn(1);
        assertEquals(0, service.sweepExpiredLocks());
        assertEquals(1, service.sweepExpiredLocks());
        verify(settlementMapper).findExpiredLocked(any(), eq(lockedAt), eq(2000L), eq(100));
        assertEquals(0, service.sweepExpiredLocks());
        verify(settlementMapper, org.mockito.Mockito.times(2)).findExpiredLocked(any(), isNull(), isNull(), eq(100));
    }

    @Test
    void settlementLifecycle_shouldUpdateUserCouponCacheIncludingNullUserIdPaths() {
        UserCoupon coupon = unusedDiscountCoupon(801L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CACHE-1", 801L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(801L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(8101L);
        when(userCouponMapper.lockCoupon(eq(801L), eq(1001L), eq("ORD-CACHE-1"), any())).thenReturn(1);

        service.lockCoupon(lockRequest(1001L, "ORD-CACHE-1", 801L, new BigDecimal("1000.00")));
        verify(userCouponCacheService).evictUnusedCoupons(1001L);

        CouponSettlement lockedForSettle = settlement(8101L, 1001L, "ORD-CACHE-1", 801L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCouponWithoutUser("ORD-CACHE-1", 801L)).thenReturn(lockedForSettle);
        when(settlementMapper.advanceToSettled(8101L, 1001L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(801L, 1001L, "ORD-CACHE-1")).thenReturn(1);
        service.settleByOrder("ORD-CACHE-1", null, 801L);
        verify(userCouponCacheService, times(2)).evictUnusedCoupons(1001L);

        CouponSettlement lockedForUnlock = settlement(8102L, 1001L, "ORD-CACHE-2", 802L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CACHE-2", 802L)).thenReturn(lockedForUnlock);
        when(settlementMapper.advanceToCancelled(8102L, 1001L)).thenReturn(1);
        when(userCouponMapper.unlockLockedCoupon(802L, 1001L, "ORD-CACHE-2")).thenReturn(1);
        CouponUnlockRequest unlockReq = new CouponUnlockRequest();
        unlockReq.setUserId(1001L);
        unlockReq.setOrderId("ORD-CACHE-2");
        unlockReq.setUserCouponId(802L);
        service.unlockCoupon(unlockReq);
        verify(userCouponCacheService, times(3)).evictUnusedCoupons(1001L);

        when(settlementMapper.selectLockedByOrderId("ORD-NULL-USER")).thenReturn(List.of());
        when(userCouponMapper.usedOwners(null, "ORD-NULL-USER")).thenReturn(List.of(1002L));
        when(orderFeignClient.getOrder("ORD-NULL-USER", null)).thenReturn(R.ok(orderResult("ORD-NULL-USER", 2, null)));
        service.unlockOrRefundByOrder("ORD-NULL-USER", null);
        verify(userCouponMapper).lockWalletsForRefund(1001L, "ORD-NULL-USER", null);
        verify(userCouponMapper, never()).refundByOrderId(any());
        verify(userCouponCacheService, times(3)).evictUnusedCoupons(1001L);
        verify(userCouponCacheService, never()).evictUnusedCoupons(1002L);
    }

    @Test
    void settleBatchByOrders_shouldNeverSwallowUnknownCommitOrInfrastructureOutageAndKeepReplayIdempotent() {
        var m1 = new com.mall.common.message.OrderPaidMessage();
        m1.setOrderId("ORD-UNK-1");
        m1.setUserId(1001L);
        m1.setCouponId(901L);
        var m2 = new com.mall.common.message.OrderPaidMessage();
        m2.setOrderId("ORD-UNK-2");
        m2.setUserId(1002L);
        m2.setCouponId(902L);
        var s1 = settlement(9101L, 1001L, "ORD-UNK-1", 901L, CouponEnums.SETTLEMENT_LOCKED);
        var s2 = settlement(9102L, 1002L, "ORD-UNK-2", 902L, CouponEnums.SETTLEMENT_LOCKED);
        var unknownCommit = new org.springframework.transaction.TransactionSystemException("commit response lost");
        when(settlementMapper.selectByOrdersAndCoupons(any(), any())).thenReturn(List.of(s1, s2));
        when(settlementMapper.advanceBatchToSettled(any(), any())).thenThrow(unknownCommit);

        var thrown = assertThrows(org.springframework.transaction.TransactionSystemException.class,
                () -> service.settleBatchByOrders(List.of(m1, m2)));
        assertEquals(unknownCommit, thrown);
        verify(settlementMapper, never()).selectByOrderAndCoupon(1001L, "ORD-UNK-1", 901L);
        verify(settlementMapper, never()).selectByOrderAndCoupon(1002L, "ORD-UNK-2", 902L);

        var s1Settled = settlement(9101L, 1001L, "ORD-UNK-1", 901L, CouponEnums.SETTLEMENT_SETTLED);
        var s2Settled = settlement(9102L, 1002L, "ORD-UNK-2", 902L, CouponEnums.SETTLEMENT_SETTLED);
        when(settlementMapper.selectByOrdersAndCoupons(any(), any())).thenReturn(List.of(s1Settled, s2Settled));
        service.settleBatchByOrders(List.of(m1, m2));
        verify(userCouponCacheService).evictUnusedCouponsBatch(List.of(1001L, 1002L));
    }

    @Test
    void settleBatchByOrders_shouldSplitOnlyOnDeterministicConflictAndPreserveFailureTraceability() {
        var m1 = new com.mall.common.message.OrderPaidMessage();
        m1.setOrderId("ORD-CONF-1");
        m1.setUserId(1001L);
        m1.setCouponId(911L);
        var m2 = new com.mall.common.message.OrderPaidMessage();
        m2.setOrderId("ORD-CONF-2");
        m2.setUserId(1002L);
        m2.setCouponId(912L);
        var s1 = settlement(9201L, 1001L, "ORD-CONF-1", 911L, CouponEnums.SETTLEMENT_LOCKED);
        var s2 = settlement(9202L, 1002L, "ORD-CONF-2", 912L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrdersAndCoupons(any(), any())).thenReturn(List.of(s1, s2));
        when(settlementMapper.advanceBatchToSettled(any(), any())).thenReturn(1);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CONF-1", 911L)).thenReturn(s1);
        when(settlementMapper.advanceToSettled(9201L, 1001L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(911L, 1001L, "ORD-CONF-1")).thenReturn(0);
        when(settlementMapper.selectByOrderAndCoupon(1002L, "ORD-CONF-2", 912L)).thenReturn(s2);
        when(settlementMapper.advanceToSettled(9202L, 1002L)).thenReturn(1);
        when(userCouponMapper.settleLockedCoupon(912L, 1002L, "ORD-CONF-2")).thenReturn(1);

        assertThrows(IllegalStateException.class, () -> service.settleBatchByOrders(List.of(m1, m2)));
        verify(userCouponMapper).settleLockedCoupon(912L, 1002L, "ORD-CONF-2");
        verify(userCouponCacheService).evictUnusedCoupons(1002L);

        var fatal = new AssertionError("oom-like fatal");
        when(settlementMapper.selectByOrdersAndCoupons(any(), any())).thenThrow(fatal);
        var thrownError = assertThrows(AssertionError.class, () -> service.settleBatchByOrders(List.of(m1, m2)));
        assertEquals(fatal, thrownError);
    }

    @Test
    void lockCouponDirectInsertUsesStaticInsertAndReplaysOnDuplicateKey() {
        var registry = new SimpleMeterRegistry();
        var metered = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator,
                transactionTemplate, orderFeignClient, userCouponCacheService, registry);
        metered.configureDirectInsert(new MockEnvironment()
                .withProperty("mall.coupon.lock.direct-insert", "true"));
        assertEquals(1.0, registry.get("mall.coupon.lock.direct_insert").gauge().value());

        UserCoupon coupon = unusedDiscountCoupon(551L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DIRECT-1", 551L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(551L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(7551L);
        when(settlementMapper.insertLocked(any(CouponSettlement.class))).thenReturn(1);
        when(userCouponMapper.lockCoupon(eq(551L), eq(1001L), eq("ORD-DIRECT-1"), any())).thenReturn(1);

        CouponLockResult result = metered.lockCoupon(lockRequest(1001L, "ORD-DIRECT-1", 551L, new BigDecimal("5999.00")));
        assertEquals(new BigDecimal("200.00"), result.getDiscountAmount());
        verify(settlementMapper).insertLocked(any(CouponSettlement.class));
        verify(settlementMapper, never()).insert(any(CouponSettlement.class));
        assertEquals(1.0, registry.get("mall.coupon.lock.direct_inserts").counter().count());

        UserCoupon raceCoupon = unusedDiscountCoupon(552L, 1001L);
        CouponSettlement winner = settlement(7552L, 1001L, "ORD-DIRECT-2", 552L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DIRECT-2", 552L)).thenReturn(null, winner);
        when(userCouponMapper.selectForLock(eq(552L), eq(1001L), any())).thenReturn(raceCoupon);
        when(userCouponMapper.selectByIdAndUser(552L, 1001L)).thenReturn(raceCoupon);
        when(idGenerator.nextId()).thenReturn(7552L);
        when(settlementMapper.insertLocked(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));
        CouponLockResult replayed = metered.lockCoupon(lockRequest(1001L, "ORD-DIRECT-2", 552L, new BigDecimal("5999.00")));
        assertEquals(new BigDecimal("200.00"), replayed.getDiscountAmount());

        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DIRECT-3", 551L)).thenReturn(null);
        when(settlementMapper.insertLocked(any(CouponSettlement.class))).thenReturn(0);
        assertThrows(IllegalStateException.class,
                () -> metered.lockCoupon(lockRequest(1001L, "ORD-DIRECT-3", 551L, new BigDecimal("5999.00"))));
        assertEquals(1.0, registry.get("mall.coupon.lock.direct_inserts").counter().count());

        UserCoupon contested = unusedDiscountCoupon(553L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DIRECT-4", 553L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(553L), eq(1001L), any())).thenReturn(contested);
        when(idGenerator.nextId()).thenReturn(7553L);
        when(settlementMapper.insertLocked(any(CouponSettlement.class))).thenReturn(1);
        when(userCouponMapper.lockCoupon(eq(553L), eq(1001L), eq("ORD-DIRECT-4"), any())).thenReturn(0);
        BizException lockLost = assertThrows(BizException.class,
                () -> metered.lockCoupon(lockRequest(1001L, "ORD-DIRECT-4", 553L, new BigDecimal("5999.00"))));
        assertEquals(ResultCode.COUPON_LOCKED.getCode(), lockLost.getCode());
        assertEquals(1.0, registry.get("mall.coupon.lock.direct_inserts").counter().count());
    }

    private OrderQueryResult orderResult(String orderId, int status, Long couponId) {
        OrderQueryResult res = new OrderQueryResult();
        res.setOrderId(orderId);
        res.setUserId(1001L);
        res.setStatus(status);
        res.setCouponId(couponId);
        return res;
    }

    private CouponLockRequest lockRequest(long userId, String orderId, long couponId, BigDecimal amount) {
        CouponLockRequest req = new CouponLockRequest();
        req.setUserId(userId);
        req.setOrderId(orderId);
        req.setUserCouponId(couponId);
        req.setOrderAmount(amount);
        return req;
    }

    private CouponSettlement settlement(long id, long userId, String orderId, long couponId, int status) {
        CouponSettlement s = new CouponSettlement();
        s.setId(id);
        s.setUserId(userId);
        s.setOrderId(orderId);
        s.setUserCouponId(couponId);
        s.setTemplateId(1002L);
        s.setStatus(status);
        s.setDiscountAmount(new BigDecimal("200.00"));
        s.setPayAmount(new BigDecimal("5799.00"));
        return s;
    }

    private UserCoupon unusedDiscountCoupon(long id, long userId) {
        UserCoupon c = new UserCoupon();
        c.setId(id);
        c.setUserId(userId);
        c.setTemplateId(1002L);
        c.setType(CouponEnums.TYPE_DISCOUNT);
        c.setDiscountValue(new BigDecimal("0.90"));
        c.setMaxDiscountAmount(new BigDecimal("200.00"));
        c.setThreshold(BigDecimal.ZERO);
        c.setTarget(CouponEnums.TARGET_ALL);
        c.setStatus(CouponEnums.COUPON_UNUSED);
        c.setExpireTime(LocalDateTime.now().plusDays(1));
        return c;
    }
}
