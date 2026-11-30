package com.mall.order.controller;

import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.order.controller.LocalPaymentController.Notification;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class LocalPaymentControllerTest {

    private final LocalPayments payments = mock(LocalPayments.class);
    private final LocalPaymentTransactions channel = mock(LocalPaymentTransactions.class);
    private final LocalPaymentController api = new LocalPaymentController(payments, channel);
    private final Notification capture = new Notification(Event.CAPTURE, BigDecimal.ONE);
    private final Notification refund = new Notification(Event.REFUND, BigDecimal.ONE);

    @AfterEach
    void clear() {
        UserContext.clear();
    }

    @Test
    void userCanOnlyReadAndRefundTheirOwnOrder() {
        assertThrows(BizException.class, () -> api.refund("a"));
        UserContext.set(22L);
        api.refund("a");
        api.detail("a");
        verify(payments).refund("a", 22L);
        verify(payments).detail("a", 22L);
        assertThrows(BizException.class, () -> api.record(33, "a", capture));
        assertThrows(BizException.class, () -> api.callback(33, "a", refund));
        assertThrows(BizException.class, () -> api.statement(33, "", 8));
        verifyNoInteractions(channel);
    }

    @Test
    void administratorCanOperateTheLocalSimulator() {
        UserContext.set(21L, "ADMIN");
        api.record(33, "a", capture);
        api.record(33, "a", refund);
        api.callback(33, "a", capture);
        api.statement(33, "last", 8);
        verify(channel).capture(33, "a", BigDecimal.ONE);
        verify(channel).refundAtChannel(33, "a", BigDecimal.ONE);
        verify(channel).apply(33, "a", Event.CAPTURE, BigDecimal.ONE);
        verify(payments).statement(33, "last", 8);
    }
}
