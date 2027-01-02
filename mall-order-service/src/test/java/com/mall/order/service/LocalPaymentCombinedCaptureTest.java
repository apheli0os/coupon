package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.LockedPaymentOrder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.CannotAcquireLockException;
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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class LocalPaymentCombinedCaptureTest {

    private static final long USER = 411L;
    private static final String ID = "Order-a";
    private static final BigDecimal TOTAL = new BigDecimal("19.99");
    private static final BigDecimal DISCOUNTED = new BigDecimal("16.40");
    private static final LocalDateTime AT = LocalDateTime.of(2026, 12, 20, 10, 0);

    private final SeckillOrderMapper orders = mock(SeckillOrderMapper.class);
    private final LocalPaymentMapper payments = mock(LocalPaymentMapper.class);

    @ParameterizedTest
    @ValueSource(strings = {"default", "disabled", "enabled", "sharding"})
    void capturePathFollowsSwitchAndDisablesUnderSharding(String mode) {
        var environment = new MockEnvironment();
        if (!mode.equals("default")) {
            environment.setProperty("mall.order.payment.combined-capture", Boolean.toString(!mode.equals("disabled")));
            environment.setActiveProfiles(mode);
        }
        var registry = new SimpleMeterRegistry();
        var transactions = new LocalPaymentTransactions(orders, payments, environment, registry);
        boolean combined = mode.equals("enabled");
        assertEquals(combined ? 1.0 : 0.0, registry.get("mall.order.payment.combined_capture").gauge().value());
        assertEquals(0.0, registry.get("mall.checkout.optimization.hits").tag("path", "combined_capture").counter().count());

        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(1);
        when(orders.payableOrder(ID, USER)).thenReturn(ID);

        transactions.capture(USER, ID, null);

        assertEquals(combined ? 1.0 : 0.0,
                registry.get("mall.checkout.optimization.hits").tag("path", "combined_capture").counter().count());

        var calls = inOrder(orders, payments);
        calls.verify(orders).lockOrderForPayment(ID, USER);
        calls.verify(payments).charge(USER, ID);
        if (combined) {
            calls.verify(payments).captureIfPayable(USER, ID, DISCOUNTED);
        } else {
            calls.verify(orders).payableOrder(ID, USER);
            calls.verify(payments).capture(USER, ID, DISCOUNTED);
        }
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCaptureFallsBackToTotalAmountWhenPayAmountIsNull() {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(null));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, TOTAL)).thenReturn(1);

        transactions.capture(USER, ID, null);

        var calls = inOrder(orders, payments);
        calls.verify(orders).lockOrderForPayment(ID, USER);
        calls.verify(payments).charge(USER, ID);
        calls.verify(payments).captureIfPayable(USER, ID, TOTAL);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCaptureRejectsMissingWrongCaseAndOwnerMismatchBeforeReadingChannel() {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(null,
                new LockedPaymentOrder("ORDER-A", USER, 0, TOTAL, DISCOUNTED, null, true),
                new LockedPaymentOrder(ID, USER + 1, 0, TOTAL, DISCOUNTED, null, true),
                new LockedPaymentOrder(ID, null, 0, TOTAL, DISCOUNTED, null, true));

        for (int attempt = 0; attempt < 4; attempt++) {
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> transactions.capture(USER, ID, null)).getCode());
        }
        verify(orders, times(4)).lockOrderForPayment(ID, USER);
        verifyNoInteractions(payments);
    }

    @Test
    void combinedCaptureReplaysExistingChargeEvenAfterOrderExpiresOrCloses() {
        var transactions = combinedTransactions();
        var existing = new Charge(ID, DISCOUNTED, AT, null);
        when(orders.lockOrderForPayment(ID, USER))
                .thenReturn(new LockedPaymentOrder(ID, USER, 2, TOTAL, DISCOUNTED, null, false));
        when(payments.charge(USER, ID)).thenReturn(existing);

        transactions.capture(USER, ID, null);
        transactions.capture(USER, ID, DISCOUNTED);
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> transactions.capture(USER, ID, TOTAL)).getCode());

        verify(orders, times(3)).lockOrderForPayment(ID, USER);
        verify(payments, times(3)).charge(USER, ID);
        verifyNoMoreInteractions(orders, payments);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void combinedCaptureRejectsPaidCancelledOrExpiredOrdersWithoutWriting(int status) {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER))
                .thenReturn(new LockedPaymentOrder(ID, USER, status, TOTAL, DISCOUNTED, null, false));
        when(payments.charge(USER, ID)).thenReturn(null);

        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> transactions.capture(USER, ID, null)).getCode());

        verify(orders).lockOrderForPayment(ID, USER);
        verify(payments).charge(USER, ID);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCaptureKeepsExternalProviderCallbackOnDirectInsertAfterExpiry() {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER))
                .thenReturn(new LockedPaymentOrder(ID, USER, 0, TOTAL, DISCOUNTED, null, false));
        when(payments.charge(USER, ID)).thenReturn(null);

        transactions.capture(USER, ID, TOTAL);

        var calls = inOrder(orders, payments);
        calls.verify(orders).lockOrderForPayment(ID, USER);
        calls.verify(payments).charge(USER, ID);
        calls.verify(payments).capture(USER, ID, TOTAL);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCaptureRejectsZeroInsertedRowsWithoutFallback() {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(0);

        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> transactions.capture(USER, ID, null)).getCode());

        verify(orders).lockOrderForPayment(ID, USER);
        verify(payments).charge(USER, ID);
        verify(payments).captureIfPayable(USER, ID, DISCOUNTED);
        verifyNoMoreInteractions(orders, payments);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 2})
    void combinedCaptureFailsOnUnexpectedInsertedCountWithoutRetry(int rows) {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(rows);

        assertThrows(IllegalStateException.class, () -> transactions.capture(USER, ID, null));

        verify(orders).lockOrderForPayment(ID, USER);
        verify(payments).charge(USER, ID);
        verify(payments, times(1)).captureIfPayable(USER, ID, DISCOUNTED);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCapturePropagatesDatabaseAndUnknownCommitFailuresWithoutRetry() {
        var transactions = combinedTransactions();
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        var failures = List.of(
                new CannotAcquireLockException("lock failed"),
                new DuplicateKeyException("charge already exists"),
                new DataAccessResourceFailureException("connection lost"),
                new TransactionSystemException("commit outcome unknown"));

        for (var failure : failures) {
            doThrow(failure).when(payments).captureIfPayable(USER, ID, DISCOUNTED);
            assertSame(failure, assertThrows(failure.getClass(), () -> transactions.capture(USER, ID, null)));
        }

        verify(orders, times(failures.size())).lockOrderForPayment(ID, USER);
        verify(payments, times(failures.size())).charge(USER, ID);
        verify(payments, times(failures.size())).captureIfPayable(USER, ID, DISCOUNTED);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void combinedCaptureCountsOnlySingleRowSqlHitsAndIgnoresMeterFailures() {
        var registry = new SimpleMeterRegistry();
        var transactions = combinedTransactions(registry);
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(0, 2, 1);

        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> transactions.capture(USER, ID, null)).getCode());
        assertThrows(IllegalStateException.class, () -> transactions.capture(USER, ID, null));
        transactions.capture(USER, ID, null);
        assertEquals(1.0, registry.get("mall.checkout.optimization.hits").tag("path", "combined_capture").counter().count());

        when(orders.lockOrderForPayment(ID, USER))
                .thenReturn(new LockedPaymentOrder(ID, USER, 2, TOTAL, DISCOUNTED, null, false));
        when(payments.charge(USER, ID)).thenReturn(new Charge(ID, DISCOUNTED, AT, null));
        transactions.capture(USER, ID, null);
        when(payments.charge(USER, ID)).thenReturn(null);
        transactions.capture(USER, ID, TOTAL);
        assertEquals(1.0, registry.get("mall.checkout.optimization.hits").tag("path", "combined_capture").counter().count());

        var brokenIncrementRegistry = mock(MeterRegistry.class);
        var brokenCounter = mock(Counter.class);
        when(brokenIncrementRegistry.counter("mall.checkout.optimization.hits", "path", "combined_capture"))
                .thenReturn(brokenCounter);
        doThrow(new IllegalStateException("counter increment failed")).when(brokenCounter).increment();
        var failingCounterTx = combinedTransactions(brokenIncrementRegistry);
        when(orders.lockOrderForPayment(ID, USER)).thenReturn(payable(DISCOUNTED));
        when(payments.charge(USER, ID)).thenReturn(null);
        when(payments.captureIfPayable(USER, ID, DISCOUNTED)).thenReturn(1);
        failingCounterTx.capture(USER, ID, null);
        verify(brokenCounter, times(1)).increment();

        var brokenRegistrationRegistry = mock(MeterRegistry.class);
        when(brokenRegistrationRegistry.counter("mall.checkout.optimization.hits", "path", "combined_capture"))
                .thenThrow(new IllegalStateException("counter registration failed"));
        combinedTransactions(brokenRegistrationRegistry).capture(USER, ID, null);
    }

    private LocalPaymentTransactions combinedTransactions() {
        return combinedTransactions(new SimpleMeterRegistry());
    }

    private LocalPaymentTransactions combinedTransactions(MeterRegistry registry) {
        return new LocalPaymentTransactions(orders, payments,
                new MockEnvironment().withProperty("mall.order.payment.combined-capture", "true"),
                registry);
    }

    private static LockedPaymentOrder payable(BigDecimal payAmount) {
        return new LockedPaymentOrder(ID, USER, 0, TOTAL, payAmount, null, true);
    }

    @Test
    void cachedActiveFlagCheckNeverCachesMissingActiveFlagConstraint() {
        var registry = new SimpleMeterRegistry();
        var tx = new LocalPaymentTransactions(orders, payments,
                new MockEnvironment()
                        .withProperty("mall.order.payment.combined-capture", "true")
                        .withProperty("mall.order.payment.cache-active-flag-check", "true"),
                registry);
        when(orders.lockConfirmedOrder(ID, USER))
                .thenReturn(new SeckillOrderMapper.LockedConfirmedOrder(ID, USER, 0, null, TOTAL, DISCOUNTED, AT, true));
        when(payments.captureIfAbsent(USER, ID, DISCOUNTED)).thenReturn(1);
        when(orders.markCaptured(ID, USER)).thenReturn(1);
        when(orders.capturedActiveFlag(ID, USER)).thenReturn(null);

        assertThrows(IllegalStateException.class,
                () -> tx.captureForDelivery(USER, ID, new com.mall.order.domain.dto.ConfirmedPayment(DISCOUNTED, null)));
        assertThrows(IllegalStateException.class,
                () -> tx.captureForDelivery(USER, ID, new com.mall.order.domain.dto.ConfirmedPayment(DISCOUNTED, null)));
        verify(orders, times(2)).capturedActiveFlag(ID, USER);
        assertEquals(0.0, registry.get("mall.order.payment.active_flag_check_skipped").counter().count());
        registry.close();
    }
}
