package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.LocalPayment;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.domain.dto.PaymentReceipt.State;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.mock.env.MockEnvironment;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class PaymentReceiptTest {
    private static final String ID = "Order-A";
    private static final long BUYER = 51L;
    private static final BigDecimal DUE = new BigDecimal("12.30");
    private static final BigDecimal ZERO = BigDecimal.ZERO;
    private static final LocalDateTime AT = LocalDateTime.of(2026, 1, 1, 10, 0, 0, 123456000);
    private static final LocalDateTime POSTED = AT.plusNanos(1000);
    private static final LocalDateTime RETURNED = AT.plusSeconds(1);
    private static final Charge CHARGED = new Charge(ID, DUE, AT, null);
    private static final Charge REVERSED = new Charge(ID, DUE, AT, RETURNED);
    private static final Ledger PAID = new Ledger(ID, DUE, POSTED, ZERO, null, LocalPayment.State.PAID, Reason.SETTLED);
    private static final Ledger REQUESTED = new Ledger(ID, DUE, POSTED, ZERO, null, LocalPayment.State.REFUND_PENDING, Reason.REQUESTED);
    private static final Ledger REFUNDED = new Ledger(ID, DUE, POSTED, DUE, RETURNED, LocalPayment.State.REFUNDED, Reason.REQUESTED);

    private static SeckillOrder order(int status) {
        var order = new SeckillOrder();
        order.setUserId(BUYER);
        order.setOrderId(ID);
        order.setStatus(status);
        order.setTotalAmount(DUE);
        order.setPayTime(status == 1 ? POSTED : null);
        return order;
    }

    private static State state(int status, Charge charge, Ledger ledger) {
        return PaymentReceipt.from(order(status), charge, ledger).state();
    }

    @Test
    void noChannelEvidenceNeverProvesPayment() {
        assertEquals(State.UNCONFIRMED, state(0, null, null));
        assertEquals(State.CLOSED, state(2, null, null));
        assertEquals(State.REVIEW, state(0, null, PAID));
        assertEquals(State.REVIEW, state(1, null, PAID));
        assertEquals(State.REVIEW, state(2, null, REFUNDED));
        assertEquals(State.REVIEW, state(3, null, null));
        assertEquals(State.REVIEW, state(4, null, null));
        var inconsistent = order(0);
        inconsistent.setPayTime(POSTED);
        assertEquals(State.REVIEW, PaymentReceipt.from(inconsistent, null, null).state());
    }

    @Test
    void synchronousAndDeferredDebitsRequireExactUnreversedEvidence() {
        for (int status : new int[]{0, 3}) {
            assertEquals(State.CAPTURED, state(status, CHARGED, null));
            assertEquals(State.REVIEW, state(status, REVERSED, null));
            assertEquals(State.REVIEW, state(status, CHARGED, PAID));
            assertEquals(State.REVIEW, state(status, new Charge("order-a", DUE, AT, null), null));
            assertEquals(State.REVIEW, state(status, new Charge(ID, DUE, null, null), null));
            assertEquals(State.REVIEW, state(status, new Charge(ID, null, AT, null), null));
            assertEquals(State.REVIEW, state(status, new Charge(ID, ZERO, AT, null), null));
        }
        assertEquals(State.REVIEW, state(1, CHARGED, null));
        assertEquals(State.REVIEW, state(2, CHARGED, null));
        assertEquals(State.REVIEW, state(2, REVERSED, null));
    }

    @Test
    void paidRequiresExactPostingTimeAndAmountWithoutARefundOnEitherSide() {
        var paid = LocalPayment.State.PAID;
        assertEquals(State.PAID, state(1, CHARGED, PAID));
        assertEquals(State.PAID, state(1, new Charge(ID, DUE, POSTED, null), PAID));
        assertEquals(State.REVIEW, state(1, new Charge(ID, DUE, POSTED.plusNanos(1000), null), PAID));
        assertEquals(State.REVIEW, state(1, REVERSED, PAID));
        for (var wrong : new Ledger[]{
                new Ledger("order-a", DUE, POSTED, ZERO, null, paid, Reason.SETTLED),
                new Ledger(ID, ZERO, POSTED, ZERO, null, paid, Reason.SETTLED),
                new Ledger(ID, DUE, AT, ZERO, null, paid, Reason.SETTLED),
                new Ledger(ID, DUE, null, ZERO, null, paid, Reason.SETTLED),
                new Ledger(ID, DUE, POSTED, DUE, null, paid, Reason.SETTLED),
                new Ledger(ID, DUE, POSTED, ZERO, RETURNED, paid, Reason.SETTLED),
                new Ledger(ID, DUE, POSTED, ZERO, null, paid, Reason.REQUESTED),
                new Ledger(ID, DUE, POSTED, null, null, paid, Reason.SETTLED),
                new Ledger(ID, DUE, POSTED, ZERO, null, null, Reason.SETTLED)}) {
            assertEquals(State.REVIEW, state(1, CHARGED, wrong));
        }
    }

    @Test
    void onlyACompleteMatchingReversalClosesTheRefund() {
        var refunded = LocalPayment.State.REFUNDED;
        assertEquals(State.REFUND_PENDING, state(1, CHARGED, REQUESTED));
        assertEquals(State.REFUND_PENDING, state(1, REVERSED, REQUESTED));
        assertEquals(State.REFUNDED, state(1, REVERSED, REFUNDED));
        assertEquals(State.REVIEW, state(1, CHARGED, REFUNDED));
        assertEquals(State.REVIEW, state(1, new Charge(ID, DUE, AT, RETURNED.plusNanos(1000)), REFUNDED));
        assertEquals(State.REVIEW, state(1, new Charge(ID, DUE, AT, AT), REQUESTED));
        assertEquals(State.REVIEW, state(1, REVERSED, new Ledger(ID, DUE, POSTED, ZERO, RETURNED, refunded, Reason.REQUESTED)));
        assertEquals(State.REVIEW, state(2, REVERSED, REFUNDED));
        assertEquals(State.REFUND_PENDING, state(2, CHARGED,
                new Ledger(ID, DUE, null, ZERO, null, LocalPayment.State.REFUND_PENDING, Reason.ORDER_CLOSED)));
        for (var reason : new Reason[]{Reason.ORDER_CLOSED, Reason.CHANNEL_REVERSED}) {
            assertEquals(State.REFUNDED, state(2, REVERSED, new Ledger(ID, DUE, null, DUE, RETURNED, refunded, reason)));
        }
    }

    @Test
    void exactQuoteSurvivesZeroPriceAndLongCouponIdsButCannotBeInvented() {
        var order = order(0);
        order.setTotalAmount(new BigDecimal("12.3"));
        assertEquals(new PaymentReceipt(ID, "51", "NONE", "12.30", State.UNCONFIRMED), PaymentReceipt.from(order, null, null));
        order.setCouponId(Long.MAX_VALUE);
        assertInvalidAmount(order);
        order.setPayAmount(ZERO);
        assertEquals(new PaymentReceipt(ID, "51", Long.toString(Long.MAX_VALUE), "0.00", State.CAPTURED),
                PaymentReceipt.from(order, new Charge(ID, ZERO, AT, null), null));
        for (var value : new String[]{"12.301", "10.001", "-0.01", "12.31"}) {
            order.setPayAmount(new BigDecimal(value));
            assertInvalidAmount(order);
        }
        order.setPayAmount(DUE);
        order.setCouponId(0L);
        assertInvalidAmount(order);
        order.setCouponId(null);
        order.setTotalAmount(null);
        assertInvalidAmount(order);
        order.setTotalAmount(new BigDecimal("10000000000.00"));
        assertInvalidAmount(order);
    }

    private static void assertInvalidAmount(SeckillOrder order) {
        var error = assertThrows(BizException.class, () -> PaymentReceipt.from(order, null, null));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(), error.getCode());
    }

    @Test
    void wrongOwnerCaseAliasAndMissingOrderAllStopBeforeReadingPaymentRows() {
        var orders = mock(SeckillOrderMapper.class);
        var payments = mock(LocalPaymentMapper.class);
        var tx = new LocalPaymentTransactions(orders, payments, new MockEnvironment(), new SimpleMeterRegistry());
        when(orders.findOwned("order-a", BUYER)).thenReturn(order(0));
        when(orders.findOwned(ID, BUYER + 1)).thenReturn(order(0));
        for (var id : new String[]{"order-a", "missing", " ", null}) {
            var error = assertThrows(BizException.class, () -> tx.receiptInSnapshot(id, BUYER));
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), error.getCode());
        }
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> tx.receiptInSnapshot(ID, BUYER + 1)).getCode());
        verifyNoInteractions(payments);
    }

    @Test
    void merchantQueryFailureNeverTurnsAnUnverifiedDebitIntoAReceiptOrAWrite() {
        var orders = mock(SeckillOrderMapper.class);
        var payments = mock(LocalPaymentMapper.class);
        var tx = new LocalPaymentTransactions(orders, payments, new MockEnvironment(), new SimpleMeterRegistry());
        var failure = new DataAccessResourceFailureException("ledger unavailable");
        when(orders.findOwned(ID, BUYER)).thenReturn(order(0));
        when(payments.charge(BUYER, ID)).thenReturn(CHARGED);
        when(payments.ledger(BUYER, ID)).thenThrow(failure);
        assertSame(failure, assertThrows(DataAccessResourceFailureException.class, () -> tx.receiptInSnapshot(ID, BUYER)));
        verify(orders).findOwned(ID, BUYER);
        verify(payments).charge(BUYER, ID);
        verify(payments).ledger(BUYER, ID);
        verifyNoMoreInteractions(orders, payments);
    }
}
