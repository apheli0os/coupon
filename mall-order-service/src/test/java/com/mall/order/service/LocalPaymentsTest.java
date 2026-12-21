package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.ConfirmationRead;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.mock.env.MockEnvironment;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class LocalPaymentsTest {

    private static final long USER = 301;
    private static final String ID = "order-1";
    private static final BigDecimal PRICE = new BigDecimal("19.99");
    private static final BigDecimal EXTRA = new BigDecimal("20.00");
    private static final LocalDateTime AT = LocalDateTime.of(2026, 1, 1, 9, 0);
    private final LocalPaymentMapper mapper = mock(LocalPaymentMapper.class);
    private final SeckillOrderMapper orders = mock(SeckillOrderMapper.class);
    private final LocalPaymentTransactions channel =
            new LocalPaymentTransactions(orders, mapper, new MockEnvironment(), new SimpleMeterRegistry());
    private final LocalPayments payments = new LocalPayments(channel, mapper, orders, new MockEnvironment(), new SimpleMeterRegistry());
    private final SeckillOrder order = new SeckillOrder();
    private final Ledger paid = new Ledger(ID, PRICE, AT, BigDecimal.ZERO, null, State.PAID, Reason.SETTLED);
    private final Ledger pending = new Ledger(ID, PRICE, AT, BigDecimal.ZERO, null, State.REFUND_PENDING, Reason.REQUESTED);
    private final Ledger refunded = new Ledger(ID, PRICE, AT, PRICE, AT, State.REFUNDED, Reason.REQUESTED);
    private final Charge captured = new Charge(ID, PRICE, AT, null);
    private final Charge returned = new Charge(ID, PRICE, AT, AT);

    @BeforeEach
    void owner() {
        order.setOrderId(ID);
        order.setUserId(USER);
        order.setTotalAmount(PRICE);
        order.setStatus(0);
        order.setPayTime(AT);
        when(orders.lockOrderForPayment(ID, USER)).thenAnswer(inv -> new SeckillOrderMapper.LockedPaymentOrder(
                order.getOrderId(), order.getUserId(), order.getStatus(), order.getTotalAmount(),
                order.getPayAmount(), order.getPayTime(), Integer.valueOf(0).equals(order.getStatus())));
        when(orders.payableOrder(ID, USER)).thenAnswer(inv -> Integer.valueOf(0).equals(order.getStatus()) ? ID : null);
        when(orders.findOwned(ID, USER)).thenReturn(order);
    }

    private LocalPaymentTransactions combinedChannel() {
        return new LocalPaymentTransactions(orders, mapper,
                new MockEnvironment().withProperty("mall.order.payment.combined-read", "true"), new SimpleMeterRegistry());
    }

    private static ConfirmationRead read(Charge charge, Ledger ledger) {
        return new ConfirmationRead(charge.orderId(), charge.capturedAmount(), charge.capturedAt(), charge.refundedAt(),
                ledger == null ? null : ledger.orderId(), ledger == null ? null : ledger.capturedAmount(),
                ledger == null ? null : ledger.paidAt(), ledger == null ? null : ledger.refundedAmount(),
                ledger == null ? null : ledger.refundedAt(), ledger == null ? null : ledger.state(), ledger == null ? null : ledger.reason());
    }

    @ParameterizedTest
    @ValueSource(strings = {"default", "enabled", "disabled", "sharding"})
    void confirmationAfterLockUsesOneJoinedOrTwoSequentialReads(String profile) {
        var environment = new MockEnvironment();
        if (!profile.equals("default")) {
            environment.setProperty("mall.order.payment.combined-read", Boolean.toString(!profile.equals("disabled")));
            environment.setActiveProfiles(profile);
        }
        var registry = new SimpleMeterRegistry();
        var configured = new LocalPaymentTransactions(orders, mapper, environment, registry);
        boolean combined = profile.equals("enabled");
        assertEquals(combined ? 1.0 : 0.0, registry.get("mall.order.payment.combined_payment_read").gauge().value());
        when(mapper.confirmation(USER, ID)).thenReturn(read(captured, paid));
        when(mapper.charge(USER, ID)).thenReturn(captured);
        when(mapper.ledger(USER, ID)).thenReturn(paid);

        assertEquals(paid, configured.apply(USER, ID, Event.CAPTURE, PRICE));

        var calls = inOrder(orders, mapper);
        calls.verify(orders).lockOrderForPayment(ID, USER);
        if (combined) {
            calls.verify(mapper).confirmation(USER, ID);
        } else {
            calls.verify(mapper).charge(USER, ID);
            calls.verify(mapper).ledger(USER, ID);
        }
        calls.verify(mapper).acknowledge(USER, ID);
        verifyNoMoreInteractions(mapper, orders);
    }

    @Test
    void combinedErrorsAndRejectedEvidenceNeverReread() {
        var combined = combinedChannel();
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> combined.apply(99, ID, Event.CAPTURE, PRICE)).getCode());
        verifyNoInteractions(mapper);

        var failure = new DataAccessResourceFailureException("confirmation read failed");
        when(mapper.confirmation(USER, ID)).thenReturn(null, read(captured, paid)).thenThrow(failure);
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> combined.apply(USER, ID, Event.CAPTURE, PRICE)).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> combined.apply(USER, ID, Event.CAPTURE, EXTRA)).getCode());
        assertSame(failure, assertThrows(DataAccessResourceFailureException.class,
                () -> combined.apply(USER, ID, Event.CAPTURE, PRICE)));
        verify(mapper, times(3)).confirmation(USER, ID);
        verifyNoMoreInteractions(mapper);
    }

    @Test
    void cashierOpensOneChargeAndDuplicateCallbacksOnlyAcknowledge() {
        when(mapper.charge(USER, ID)).thenReturn(null, captured);
        when(mapper.ledger(USER, ID)).thenReturn(null, paid);
        when(orders.pay(ID, USER)).thenReturn(1);
        payments.pay(ID, USER);
        assertEquals(paid, channel.apply(USER, ID, Event.CAPTURE, PRICE));
        channel.capture(USER, ID, PRICE);
        verify(mapper).capture(USER, ID, PRICE);
        verify(orders).pay(ID, USER);
        verify(mapper).enter(USER, ID, PRICE, AT, State.PAID, Reason.SETTLED);
        assertEquals(paid, payments.detail(ID, USER));
    }

    @Test
    void missingOwnerExpiredAndHistoricalOrdersCannotOpenANewCharge() {
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), assertThrows(BizException.class, () -> payments.pay(ID, 99)).getCode());
        assertThrows(BizException.class, () -> payments.detail(ID, 99));
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new SeckillOrderMapper.LockedPaymentOrder(
                ID, USER, 0, PRICE, null, AT, false));
        assertThrows(BizException.class, () -> payments.pay(ID, USER));
        order.setStatus(1);
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new SeckillOrderMapper.LockedPaymentOrder(
                ID, USER, 1, PRICE, null, AT, false));
        assertThrows(BizException.class, () -> channel.capture(USER, ID, PRICE));
        assertNull(payments.detail(ID, USER));
        assertThrows(BizException.class, () -> channel.requestRefund(USER, ID));
        verify(mapper, never()).capture(USER, ID, PRICE);
    }

    @Test
    void callbackBodyCannotCreateAChannelPaymentOrChangeItsAmount() {
        assertThrows(BizException.class, () -> channel.apply(USER, ID, Event.CAPTURE, PRICE));
        assertThrows(BizException.class, () -> channel.refundAtChannel(USER, ID, PRICE));
        when(mapper.charge(USER, ID)).thenReturn(captured);
        assertThrows(BizException.class, () -> channel.apply(USER, ID, Event.REFUND, PRICE));
        assertThrows(BizException.class, () -> channel.apply(USER, ID, Event.CAPTURE, EXTRA));
        assertThrows(BizException.class, () -> channel.capture(USER, ID, EXTRA));
        assertThrows(BizException.class, () -> channel.refundAtChannel(USER, ID, EXTRA));
        assertThrows(BizException.class, () -> channel.refundAtChannel(USER, ID, null));
        verify(orders, never()).pay(ID, USER);
    }

    @Test
    void actualWrongChargeCancelsTheOrderAndSchedulesAFullRefund() {
        when(mapper.charge(USER, ID)).thenReturn(new Charge(ID, EXTRA, AT, null));
        when(mapper.ledger(USER, ID)).thenReturn(null, pending);
        channel.apply(USER, ID, Event.CAPTURE, EXTRA);
        verify(mapper).enter(USER, ID, EXTRA, null, State.REFUND_PENDING, Reason.AMOUNT_MISMATCH);
        verify(orders).cancel(ID, USER);
        verify(mapper).schedule(USER, ID);
        verify(orders, never()).pay(ID, USER);
    }

    @Test
    void timeoutAfterDebitRequiresARefund() {
        when(mapper.charge(USER, ID)).thenReturn(captured);
        when(mapper.ledger(USER, ID)).thenReturn(null, pending);
        channel.apply(USER, ID, Event.CAPTURE, PRICE);
        verify(mapper).enter(USER, ID, PRICE, null, State.REFUND_PENDING, Reason.ORDER_CLOSED);
        verify(orders).cancelExpired(ID, USER);
    }

    @Test
    void refundBeforeCaptureNotificationNeverMarksAnOrderPaid() {
        when(mapper.charge(USER, ID)).thenReturn(returned);
        when(mapper.ledger(USER, ID)).thenReturn(null, refunded, refunded);
        assertEquals(refunded, channel.apply(USER, ID, Event.REFUND, PRICE));
        assertEquals(refunded, channel.apply(USER, ID, Event.CAPTURE, PRICE));
        verify(orders).cancel(ID, USER);
        verify(mapper).finishRefund(USER, ID, AT);
        verify(orders, never()).pay(ID, USER);
    }

    @Test
    void queuedRefundCanBeDeliveredAgainAfterChannelCredit() {
        when(mapper.charge(USER, ID)).thenReturn(captured, captured, returned);
        when(mapper.ledger(USER, ID)).thenReturn(paid, pending, pending, pending, refunded);
        assertEquals(refunded, payments.refund(ID, USER));
        assertEquals(refunded, payments.refund(ID, USER));
        verify(mapper).requestRefund(USER, ID);
        verify(mapper).refund(USER, ID);
        verify(mapper).finishRefund(USER, ID, AT);
        assertThrows(BizException.class, () -> payments.pay(ID, USER));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void userRefundMayArriveAfterDebitBeforeTheFirstMerchantNotification(boolean combined) {
        when(mapper.charge(USER, ID)).thenReturn(captured);
        when(mapper.ledger(USER, ID)).thenReturn(null);
        when(mapper.confirmation(USER, ID)).thenReturn(read(captured, null));
        when(orders.pay(ID, USER)).thenReturn(1);
        (combined ? combinedChannel() : channel).requestRefund(USER, ID);
        verify(mapper).enter(USER, ID, PRICE, AT, State.PAID, Reason.SETTLED);
        verify(mapper).requestRefund(USER, ID);
        verify(mapper).schedule(USER, ID);
    }

    @Test
    void statementReadsBothSidesAndAdvancesAfterTheLastReturnedId() {
        when(mapper.channelPage(USER, "", 3)).thenReturn(List.of(new Charge("a", PRICE, AT, null), new Charge("c", PRICE, AT, null)));
        when(mapper.merchantPage(USER, "", 3)).thenReturn(List.of(new Ledger("b", PRICE, AT, BigDecimal.ZERO, null, State.PAID, Reason.SETTLED)));
        var page = payments.statement(USER, "", 2);
        assertEquals(List.of("MISSING_MERCHANT", "MISSING_CHANNEL"), page.records().stream().map(r -> r.result()).toList());
        assertEquals("b", page.nextCursor());
        assertNull(payments.statement(USER, "c", 2).nextCursor());
        assertThrows(BizException.class, () -> payments.statement(USER, "", 101));
        assertEquals("CAPTURE_AMOUNT_DIFFERENCE", LocalPayments.compare(new Charge(ID, EXTRA, AT, null), paid));
        assertEquals("PENDING_REFUND", LocalPayments.compare(captured, pending));
        assertEquals("REFUND_DIFFERENCE", LocalPayments.compare(captured, refunded));
        assertEquals("REFUND_DIFFERENCE", LocalPayments.compare(returned, paid));
        assertEquals("MATCH", LocalPayments.compare(returned, refunded));
        assertEquals("MATCH", LocalPayments.compare(captured, paid));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lockWaitCrossingPaymentDeadlineRejectsSimulatedCaptureWhileKeepingExternalNotificationRefundIdempotent(boolean combined) {
        var transactions = combined ? combinedChannel() : channel;
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(new SeckillOrderMapper.LockedPaymentOrder(
                ID, USER, 0, PRICE, null, AT, true));
        when(orders.payableOrder(ID, USER)).thenReturn(null);
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> transactions.capture(USER, ID, null)).getCode());
        verify(mapper, never()).capture(USER, ID, PRICE);

        var expiredPending = new Ledger(ID, PRICE, null, BigDecimal.ZERO, null, State.REFUND_PENDING, Reason.ORDER_CLOSED);
        when(mapper.charge(USER, ID)).thenReturn(null, captured, returned, returned);
        when(mapper.ledger(USER, ID)).thenReturn(null, expiredPending, refunded, refunded);
        if (combined) {
            when(mapper.confirmation(USER, ID)).thenReturn(read(captured, null),
                    read(returned, expiredPending), read(returned, refunded));
            when(mapper.ledger(USER, ID)).thenReturn(refunded);
        }
        when(orders.pay(ID, USER)).thenReturn(0);
        transactions.capture(USER, ID, PRICE);
        verify(mapper).capture(USER, ID, PRICE);
        assertEquals(expiredPending, transactions.apply(USER, ID, Event.CAPTURE, PRICE));
        verify(orders).cancelExpired(ID, USER);
        verify(mapper).enter(USER, ID, PRICE, null, State.REFUND_PENDING, Reason.ORDER_CLOSED);
        verify(mapper).schedule(USER, ID);
        assertEquals(refunded, transactions.apply(USER, ID, Event.REFUND, PRICE));
        assertEquals(refunded, transactions.apply(USER, ID, Event.REFUND, PRICE));
    }
}
