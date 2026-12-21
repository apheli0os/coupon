package com.mall.order.service;

import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.LocalPaymentMapper.BatchCharge;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.LockedConfirmedOrder;
import com.mall.order.service.LocalPaymentTransactions.ConfirmedCapture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.mock.env.MockEnvironment;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class LocalPaymentCaptureBatchTest {

    private static final Delivery FIRST = new Delivery(81L, "Order-a");
    private static final Delivery SECOND = new Delivery(97L, "Order-b");
    private static final List<Delivery> REVERSED = List.of(SECOND, FIRST);
    private static final BigDecimal PRICE = new BigDecimal("10.00");
    private static final BigDecimal DISCOUNTED_PRICE = new BigDecimal("8.20");
    private static final List<BatchCharge> CHARGES = List.of(
            new BatchCharge(FIRST.userId(), FIRST.orderId(), PRICE),
            new BatchCharge(SECOND.userId(), SECOND.orderId(), DISCOUNTED_PRICE));

    private final SeckillOrderMapper orders = mock(SeckillOrderMapper.class);
    private final LocalPaymentMapper payments = mock(LocalPaymentMapper.class);
    private final LocalPaymentTransactions service = service(new MockEnvironment());

    @Test
    void batchUsesLockedAmountsAndWritesExactlyOnceAfterTheFreshEligibilityRead() {
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(eligibleRows());
        when(payments.canCaptureBatch(REVERSED, 2)).thenReturn(true);
        when(payments.insertBatchCharges(CHARGES)).thenReturn(2);

        assertTrue(service.captureBatch(REVERSED));

        var calls = inOrder(orders, payments);
        calls.verify(orders).lockPaymentBatch(REVERSED);
        calls.verify(payments).canCaptureBatch(REVERSED, 2);
        calls.verify(payments).insertBatchCharges(CHARGES);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void rejectsInvalidBatchAndShardingBeforeAnyMapperCall() {
        var sharding = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true");
        sharding.setActiveProfiles("sharding");
        assertFalse(service(sharding).captureBatch(REVERSED));
        assertFalse(service.captureBatch(null));
        assertFalse(service.captureBatch(List.of()));
        assertFalse(service.captureBatch(List.of(FIRST)));
        assertFalse(service.captureBatch(IntStream.rangeClosed(1, 17).mapToObj(n -> new Delivery(n, "Order-" + n)).toList()));
        assertFalse(service.captureBatch(List.of(FIRST, FIRST)));
        assertFalse(service.captureBatch(List.of(FIRST, new Delivery(SECOND.userId(), FIRST.orderId()))));
        assertFalse(service.captureBatch(List.of(FIRST, new Delivery(SECOND.userId(), "订单"))));
        assertFalse(service.captureBatch(Arrays.asList(FIRST, null)));
        verifyNoInteractions(orders, payments);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "wrong-owner", "wrong-case", "closed", "expired"})
    void missingOrIneligibleLockedIdentityCannotReachTheChannel(String reason) {
        var first = eligibleRows().get(0);
        var other = switch (reason) {
            case "wrong-owner" -> new LockedConfirmedOrder(SECOND.orderId(), FIRST.userId(), 0, null, PRICE, null, null, true);
            case "wrong-case" -> new LockedConfirmedOrder("ORDER-B", SECOND.userId(), 0, null, PRICE, null, null, true);
            case "closed" -> new LockedConfirmedOrder(SECOND.orderId(), SECOND.userId(), 2, null, PRICE, null, null, false);
            case "expired" -> new LockedConfirmedOrder(SECOND.orderId(), SECOND.userId(), 0, null, PRICE, null, null, false);
            default -> first;
        };
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(reason.equals("missing") ? List.of(first) : List.of(first, other));

        assertFalse(service.captureBatch(REVERSED));
        verifyNoInteractions(payments);
    }

    @Test
    void postLockIneligibilityDoesNotWriteAnyCharge() {
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(eligibleRows());
        when(payments.canCaptureBatch(REVERSED, 2)).thenReturn(false);

        assertFalse(service.captureBatch(REVERSED));

        var calls = inOrder(orders, payments);
        calls.verify(orders).lockPaymentBatch(REVERSED);
        calls.verify(payments).canCaptureBatch(REVERSED, 2);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void lockFailurePropagatesWithoutAChannelQuery() {
        var failure = new CannotAcquireLockException("batch lock failed");
        when(orders.lockPaymentBatch(REVERSED)).thenThrow(failure);
        assertSame(failure, assertThrows(CannotAcquireLockException.class, () -> service.captureBatch(REVERSED)));
        verifyNoInteractions(payments);
    }

    @Test
    void incompleteWriteAndDuplicateKeyNeverReturnFallback() {
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(eligibleRows());
        when(payments.canCaptureBatch(REVERSED, 2)).thenReturn(true);
        var duplicate = new DuplicateKeyException("charge exists");
        when(payments.insertBatchCharges(CHARGES)).thenReturn(1).thenThrow(duplicate);

        assertThrows(IllegalStateException.class, () -> service.captureBatch(REVERSED));
        assertSame(duplicate, assertThrows(DuplicateKeyException.class, () -> service.captureBatch(REVERSED)));
    }

    private LocalPaymentTransactions service(MockEnvironment environment) {
        return new LocalPaymentTransactions(orders, payments, environment, new SimpleMeterRegistry());
    }

    @Test
    void confirmationsAreJoinedByIdentityAndCheckedBeforeAnyChannelWrite() {
        var requests = confirmed(DISCOUNTED_PRICE, 42L);
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(eligibleRows());
        when(payments.canCaptureBatch(REVERSED, 2)).thenReturn(true).thenReturn(false);
        when(payments.insertBatchCharges(CHARGES)).thenReturn(2);
        assertTrue(service.captureConfirmedBatch(requests));
        assertFalse(service.captureConfirmedBatch(requests));
        var calls = inOrder(orders, payments);
        calls.verify(orders).lockPaymentBatch(REVERSED);
        calls.verify(payments).canCaptureBatch(REVERSED, 2);
        calls.verify(payments).insertBatchCharges(CHARGES);
        calls.verify(orders).lockPaymentBatch(REVERSED);
        calls.verify(payments).canCaptureBatch(REVERSED, 2);
        verifyNoMoreInteractions(orders, payments);
    }

    @Test
    void staleOrMalformedConfirmationReturnsToSingleWithoutChargingNeighbors() {
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(eligibleRows());
        assertFalse(service.captureConfirmedBatch(confirmed(DISCOUNTED_PRICE, null)));
        assertFalse(service.captureConfirmedBatch(confirmed(PRICE, 42L)));
        assertFalse(service.captureConfirmedBatch(confirmed(DISCOUNTED_PRICE, 43L)));
        assertFalse(service.captureConfirmedBatch(confirmed(DISCOUNTED_PRICE.setScale(1), 42L)));
        assertFalse(service.captureConfirmedBatch(confirmed(null, 42L)));
        when(orders.lockPaymentBatch(REVERSED)).thenReturn(List.of(eligibleRows().get(0),
                new LockedConfirmedOrder(SECOND.orderId(), SECOND.userId(), 0, 42L, PRICE, null, null, true)));
        assertFalse(service.captureConfirmedBatch(confirmed(PRICE, 42L)));
        verifyNoInteractions(payments);
    }

    @Test
    void missingDuplicateAndShardedRequestsNeverLockABatch() {
        var pair = confirmed(DISCOUNTED_PRICE, 42L);
        var sharding = new MockEnvironment();
        sharding.setActiveProfiles("sharding");
        assertFalse(service(sharding).captureConfirmedBatch(pair));
        assertFalse(service.captureConfirmedBatch(null));
        assertFalse(service.captureConfirmedBatch(List.of(pair.get(0))));
        assertFalse(service.captureConfirmedBatch(List.of(pair.get(0), pair.get(0))));
        assertFalse(service.captureConfirmedBatch(List.of(pair.get(0), new ConfirmedCapture(FIRST, null))));
        verifyNoInteractions(orders, payments);
    }

    private static List<ConfirmedCapture> confirmed(BigDecimal amount, Long couponId) {
        return List.of(new ConfirmedCapture(SECOND, new ConfirmedPayment(amount, couponId)),
                new ConfirmedCapture(FIRST, new ConfirmedPayment(PRICE, null)));
    }

    private static List<LockedConfirmedOrder> eligibleRows() {
        return List.of(new LockedConfirmedOrder(FIRST.orderId(), FIRST.userId(), 0, null, PRICE, null, null, true),
                new LockedConfirmedOrder(SECOND.orderId(), SECOND.userId(), 0, 42L, PRICE, DISCOUNTED_PRICE, null, true));
    }
}
