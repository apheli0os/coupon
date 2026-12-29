package com.mall.order.controller;

import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.order.controller.LocalPaymentController.Notification;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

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
    void receiptRequiresLoginAndNeverTakesTheBuyerFromTheRequestEvenForAdmins() throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(api).setControllerAdvice(new GlobalExceptionHandler()).build();
        var path = "/api/orders/Orig-Order/payment-receipt";
        mvc.perform(get(path).accept(MediaType.APPLICATION_JSON))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.code").value(ResultCode.UNAUTHORIZED.getCode()))
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "private, no-store"))
                .andExpect(jsonPath("$.data").doesNotExist());
        verifyNoInteractions(payments, channel);

        UserContext.set(Long.MAX_VALUE, "ADMIN");
        var receipt = new PaymentReceipt("Orig-Order", Long.toString(Long.MAX_VALUE), "NONE", "17.00", PaymentReceipt.State.CAPTURED);
        when(channel.receiptInSnapshot("Orig-Order", Long.MAX_VALUE)).thenReturn(receipt);
        mvc.perform(get(path).param("userId", "33").param("awaitPosting", "true"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "private, no-store"))
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.orderId").value("Orig-Order"))
                .andExpect(jsonPath("$.data.userId").isString())
                .andExpect(jsonPath("$.data.userId").value("9223372036854775807"))
                .andExpect(jsonPath("$.data.couponId").value("NONE"))
                .andExpect(jsonPath("$.data.payAmount").isString())
                .andExpect(jsonPath("$.data.payAmount").value("17.00"))
                .andExpect(jsonPath("$.data.state").value("CAPTURED"));
        verify(channel).receiptInSnapshot("Orig-Order", Long.MAX_VALUE);
        verifyNoMoreInteractions(channel);
        verifyNoInteractions(payments);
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
