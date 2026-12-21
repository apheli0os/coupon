package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.LockedConfirmedOrder;
import com.mall.order.mapper.SeckillOrderMapper.LockedPaymentOrder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class LocalPaymentConfirmedTest {

    private static final long USER = 601L;
    private static final String ID = "Order-c";
    private static final BigDecimal TOTAL = new BigDecimal("19.99");
    private static final BigDecimal DISCOUNTED = new BigDecimal("12.30");
    private static final long COUPON = 501L;
    private static final LocalDateTime AT = LocalDateTime.of(2026, 12, 20, 10, 0);

    private final SeckillOrderMapper orders = mock(SeckillOrderMapper.class);
    private final LocalPaymentMapper mapper = mock(LocalPaymentMapper.class);

    @ParameterizedTest
    @ValueSource(strings = {"default", "combined", "sharding", "batched"})
    void uncontendedConfirmationUsesDualTransactionsAndChecksPostLockDeadline(String mode) {
        var env = new MockEnvironment();
        if (mode.equals("combined")) {
            env.setProperty("mall.order.payment.combined-capture", "true");
        } else if (mode.equals("sharding")) {
            env.setActiveProfiles("sharding");
            env.setProperty("mall.order.payment.combined-capture", "true");
            env.setProperty("mall.order.payment.capture-batches", "true");
        } else if (mode.equals("batched")) {
            env.setProperty("mall.order.payment.capture-batches", "true");
        }
        var tx = new LocalPaymentTransactions(orders, mapper, env, new SimpleMeterRegistry());
        var payments = new LocalPayments(tx, mapper, orders, env, new SimpleMeterRegistry());
        var charge = new Charge(ID, DISCOUNTED, AT, null);
        var paidLedger = new Ledger(ID, DISCOUNTED, AT, BigDecimal.ZERO, null, State.PAID, Reason.SETTLED);
        var entity = new SeckillOrder();
        entity.setOrderId(ID);
        entity.setUserId(USER);
        entity.setPayTime(AT);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, DISCOUNTED, true));
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new LockedPaymentOrder(ID, USER, 0, TOTAL, DISCOUNTED, AT, true));
        when(orders.payableOrder(ID, USER)).thenReturn(ID);
        when(orders.pay(ID, USER)).thenReturn(1);
        when(orders.findOwned(ID, USER)).thenReturn(entity);
        when(mapper.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(1);
        when(mapper.charge(USER, ID)).thenReturn(null, charge);
        when(mapper.ledger(USER, ID)).thenReturn(null);

        payments.payConfirmed(ID, USER, new ConfirmedPayment(DISCOUNTED, COUPON));

        var calls = inOrder(orders, mapper);
        calls.verify(orders).lockConfirmedOrder(ID, USER);
        calls.verify(mapper).charge(USER, ID);
        if (mode.equals("combined")) {
            calls.verify(mapper).captureIfPayable(USER, ID, DISCOUNTED);
        } else {
            calls.verify(orders).payableOrder(ID, USER);
            calls.verify(mapper).capture(USER, ID, DISCOUNTED);
        }
        calls.verify(orders).lockOrderForPayment(ID, USER);
        calls.verify(mapper).charge(USER, ID);
        calls.verify(mapper).ledger(USER, ID);
        calls.verify(orders).pay(ID, USER);
        calls.verify(orders).findOwned(ID, USER);
        calls.verify(mapper).enter(USER, ID, DISCOUNTED, AT, State.PAID, Reason.SETTLED);
        calls.verify(mapper).acknowledge(USER, ID);
        verify(orders, never()).lockPaymentBatch(org.mockito.ArgumentMatchers.anyList());
        assertEquals(paidLedger.state(), State.PAID);
        verifyNoMoreInteractions(orders, mapper);
    }

    @Test
    void noCouponFallsBackToTotalAmountWhenPayAmountIsNull() {
        var tx = transactions(new MockEnvironment());
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, TOTAL, null, true));
        when(orders.payableOrder(ID, USER)).thenReturn(ID);
        when(mapper.charge(USER, ID)).thenReturn(null);

        tx.captureConfirmed(USER, ID, TOTAL, null);

        verify(mapper).capture(USER, ID, TOTAL);
    }

    @Test
    void rejectsCouponWithMissingPayAmountAndAbnormalOrderAmountsWithoutFallback() {
        var tx = transactions(new MockEnvironment());
        when(mapper.charge(USER, ID)).thenReturn(null);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, null, true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, COUPON)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, 0L, TOTAL, DISCOUNTED, true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, null)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, -1L, TOTAL, DISCOUNTED, true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, COUPON)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, new BigDecimal("-1.00"), null, true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, new BigDecimal("0.00"), null)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, TOTAL, new BigDecimal("-0.01"), true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, new BigDecimal("0.00"), null)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, new BigDecimal("25.00"), true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, new BigDecimal("25.00"), COUPON)).getCode());

        when(mapper.charge(USER, ID)).thenReturn(new Charge(ID, TOTAL, AT, null));
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, null, true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, COUPON)).getCode());

        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
        verify(mapper, never()).captureIfPayable(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void rejectsPriceChangeCouponMismatchRoundingAndInvalidParametersWithoutCapturing() {
        var tx = transactions(new MockEnvironment());
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, DISCOUNTED, true));
        when(mapper.charge(USER, ID)).thenReturn(null);

        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, COUPON)).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, null)).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, COUPON + 1)).getCode());

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, TOTAL, new BigDecimal("12.304"), true));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, null)).getCode());

        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, " ", DISCOUNTED, null)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, new BigDecimal("12.3"), null)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, new BigDecimal("-1.00"), null)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, 0L)).getCode());

        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
        verify(mapper, never()).captureIfPayable(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void rejectsForeignWrongCaseAndExpiredAfterLockWithoutWritingCharge() {
        var tx = transactions(new MockEnvironment());
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(null,
                new LockedConfirmedOrder("ORDER-C", USER, 0, null, TOTAL, TOTAL, null, true),
                new LockedConfirmedOrder(ID, USER + 1, 0, null, TOTAL, TOTAL, null, true));
        for (int i = 0; i < 3; i++) {
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, null)).getCode());
        }
        verifyNoInteractions(mapper);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, TOTAL, TOTAL, true));
        when(mapper.charge(USER, ID)).thenReturn(null);
        when(orders.payableOrder(ID, USER)).thenReturn(null);
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, null)).getCode());
        verify(mapper, never()).capture(USER, ID, TOTAL);
    }

    @Test
    void existingChargeCannotBeDebitedWithAnotherAmountOrCouponButReplaysExactMatch() {
        var env = new MockEnvironment();
        var tx = transactions(env);
        var payments = new LocalPayments(tx, mapper, orders, env, new SimpleMeterRegistry());
        var existing = new Charge(ID, DISCOUNTED, AT, null);
        var paidLedger = new Ledger(ID, DISCOUNTED, AT, BigDecimal.ZERO, null, State.PAID, Reason.SETTLED);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(1, COUPON, TOTAL, DISCOUNTED, false));
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new LockedPaymentOrder(ID, USER, 1, TOTAL, DISCOUNTED, AT, false));
        when(mapper.charge(USER, ID)).thenReturn(existing);
        when(mapper.ledger(USER, ID)).thenReturn(paidLedger);

        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> payments.payConfirmed(ID, USER, new ConfirmedPayment(TOTAL, COUPON))).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> payments.payConfirmed(ID, USER, new ConfirmedPayment(DISCOUNTED, null))).getCode());
        verify(orders, never()).lockOrderForPayment(ID, USER);

        payments.payConfirmed(ID, USER, new ConfirmedPayment(DISCOUNTED, COUPON));
        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
        verify(mapper).acknowledge(USER, ID);
    }

    @Test
    void existingMismatchedProviderChargeRejectsBothOrderAmountAndProviderAmount() {
        var tx = transactions(new MockEnvironment());
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, null, TOTAL, TOTAL, true));
        when(mapper.charge(USER, ID)).thenReturn(new Charge(ID, DISCOUNTED, AT, null));

        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, TOTAL, null)).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureConfirmed(USER, ID, DISCOUNTED, null)).getCode());
        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void refundedChargeCounterexampleNeverMarksOrderPaidOrCreatesSecondCharge() {
        var env = new MockEnvironment();
        var tx = transactions(env);
        var payments = new LocalPayments(tx, mapper, orders, env, new SimpleMeterRegistry());
        var refundedCharge = new Charge(ID, DISCOUNTED, AT, AT);
        var refundedLedger = new Ledger(ID, DISCOUNTED, null, DISCOUNTED, AT, State.REFUNDED, Reason.CHANNEL_REVERSED);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, DISCOUNTED, true));
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new LockedPaymentOrder(ID, USER, 0, TOTAL, DISCOUNTED, null, true));
        when(mapper.charge(USER, ID)).thenReturn(refundedCharge);
        when(mapper.ledger(USER, ID)).thenReturn(null, refundedLedger);

        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> payments.payConfirmed(ID, USER, new ConfirmedPayment(DISCOUNTED, COUPON))).getCode());
        verify(orders).cancel(ID, USER);
        verify(orders, never()).pay(ID, USER);
        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
        verify(mapper).finishRefund(USER, ID, AT);
    }

    @Test
    void unknownCommitFailurePropagatesWithoutReDebit() {
        var tx = transactions(new MockEnvironment());
        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(0, COUPON, TOTAL, DISCOUNTED, true));
        when(orders.payableOrder(ID, USER)).thenReturn(ID);
        when(mapper.charge(USER, ID)).thenReturn(null);
        var failures = List.of(
                new TransactionSystemException("commit outcome unknown"),
                new DataAccessResourceFailureException("connection lost"),
                new DuplicateKeyException("duplicate charge"));

        for (var failure : failures) {
            doThrow(failure).when(mapper).capture(USER, ID, DISCOUNTED);
            assertSame(failure, assertThrows(failure.getClass(), () -> tx.captureConfirmed(USER, ID, DISCOUNTED, COUPON)));
        }
        verify(mapper, times(failures.size())).capture(USER, ID, DISCOUNTED);
        verify(mapper, never()).enter(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void pendingRefundDuringReplayFinishesRefundAndReportsNonSuccess() {
        var env = new MockEnvironment();
        var tx = transactions(env);
        var payments = new LocalPayments(tx, mapper, orders, env, new SimpleMeterRegistry());
        var charge = new Charge(ID, DISCOUNTED, AT, null);
        var returned = new Charge(ID, DISCOUNTED, AT, AT);
        var pending = new Ledger(ID, DISCOUNTED, AT, BigDecimal.ZERO, null, State.REFUND_PENDING, Reason.REQUESTED);
        var refunded = new Ledger(ID, DISCOUNTED, AT, DISCOUNTED, AT, State.REFUNDED, Reason.REQUESTED);

        when(orders.lockConfirmedOrder(ID, USER)).thenReturn(confirmed(1, COUPON, TOTAL, DISCOUNTED, false));
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new LockedPaymentOrder(ID, USER, 1, TOTAL, DISCOUNTED, AT, false));
        when(mapper.charge(USER, ID)).thenReturn(charge, charge, charge, returned);
        when(mapper.ledger(USER, ID)).thenReturn(pending, pending, pending, refunded);

        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> payments.payConfirmed(ID, USER, new ConfirmedPayment(DISCOUNTED, COUPON))).getCode());
        verify(mapper).refund(USER, ID);
        verify(mapper).finishRefund(USER, ID, AT);
        verify(mapper, never()).capture(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
        verify(orders, never()).pay(ID, USER);
    }

    @Test
    void hasChargeReadsOnlyOwnedChannelRecord() {
        var env = new MockEnvironment();
        var payments = new LocalPayments(transactions(env), mapper, orders, env, new SimpleMeterRegistry());
        when(mapper.charge(USER, ID)).thenReturn(null, new Charge(ID, DISCOUNTED, AT, null));
        assertEquals(false, payments.hasCharge(USER, ID));
        assertEquals(true, payments.hasCharge(USER, ID));
        verify(mapper, times(2)).charge(USER, ID);
    }

    private LocalPaymentTransactions transactions(MockEnvironment environment) {
        return new LocalPaymentTransactions(orders, mapper, environment, new SimpleMeterRegistry());
    }

    private static LockedConfirmedOrder confirmed(int status, Long couponId, BigDecimal total, BigDecimal pay, boolean payable) {
        return new LockedConfirmedOrder(ID, USER, status, couponId, total, pay, null, payable);
    }
}
