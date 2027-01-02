package com.mall.order.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.ConfirmedPaymentRequest;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.domain.dto.LocalPayment.Receipt;
import com.mall.order.domain.dto.OrderApplyCouponDTO;
import com.mall.order.service.OrderListService;
import com.mall.order.service.OrderService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderControllerConfirmedPaymentTest {

    private final ObjectMapper json = new ObjectMapper();
    private final OrderService orders = mock(OrderService.class);
    private final OrderController controller = new OrderController(orders, mock(OrderListService.class));

    @AfterEach
    void clearContext() {
        UserContext.clear();
    }

    @Test
    void versionedPaymentReturnsTheAuthenticatedBuyersActualPostingState() throws Exception {
        UserContext.set(1001L, "USER");
        var body = json.readValue("""
                {"expectedPayAmount":"12.30","expectedCouponId":"501"}
                """, ConfirmedPaymentRequest.class);
        var expected = Receipt.captured("ORD-2", MerchantStatus.PENDING);
        when(orders.payWithReceipt("ORD-2", 1001L, new ConfirmedPayment(new BigDecimal("12.30"), 501L)))
                .thenReturn(expected);
        assertEquals(expected, controller.payWithReceipt("ORD-2", body).getData());
        assertThrows(BizException.class, () -> controller.payWithReceipt("ORD-2", null));
    }

    @Test
    void acceptsCanonicalNoCouponAndCouponRequests() throws Exception {
        UserContext.set(1001L, "USER");

        ConfirmedPaymentRequest noCoupon = json.readValue(
                "{\"expectedPayAmount\":\"12.30\",\"expectedCouponId\":\"NONE\"}",
                ConfirmedPaymentRequest.class);
        R<Void> first = controller.payConfirmed("ORD-1", noCoupon);
        assertTrue(first.isSuccess());
        verify(orders).payConfirmed("ORD-1", 1001L, new ConfirmedPayment(new BigDecimal("12.30"), null));

        ConfirmedPaymentRequest withCoupon = json.readValue(
                "{\"expectedPayAmount\":\"0.00\",\"expectedCouponId\":\"9223372036854775807\"}",
                ConfirmedPaymentRequest.class);
        R<Void> second = controller.payConfirmed("ORD-2", withCoupon);
        assertTrue(second.isSuccess());
        verify(orders).payConfirmed("ORD-2", 1001L, new ConfirmedPayment(new BigDecimal("0.00"), Long.MAX_VALUE));

        ConfirmedPaymentRequest maxAmount = json.readValue(
                "{\"expectedPayAmount\":\"9999999999.99\",\"expectedCouponId\":\"1\"}",
                ConfirmedPaymentRequest.class);
        assertTrue(controller.payConfirmed("ORD-3", maxAmount).isSuccess());
        verify(orders).payConfirmed("ORD-3", 1001L, new ConfirmedPayment(new BigDecimal("9999999999.99"), 1L));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"expectedPayAmount\":12.30,\"expectedCouponId\":\"NONE\"}",
            "{\"expectedPayAmount\":\"12.30\",\"expectedCouponId\":501}",
            "{\"expectedPayAmount\":true,\"expectedCouponId\":\"NONE\"}",
            "{\"expectedPayAmount\":\"12.30\",\"expectedCouponId\":false}",
            "{\"expectedPayAmount\":{},\"expectedCouponId\":\"NONE\"}",
            "{\"expectedPayAmount\":\"12.30\",\"expectedCouponId\":[]}"
    })
    void rejectsNonStringJsonFields(String payload) {
        assertThrows(MismatchedInputException.class, () -> json.readValue(payload, ConfirmedPaymentRequest.class));
    }

    @Test
    void rejectsMissingNullAndUnauthenticatedRequests() {
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), assertThrows(BizException.class,
                () -> controller.payConfirmed("ORD-1", new ConfirmedPaymentRequest("12.30", "NONE"))).getCode());

        UserContext.set(1001L, "USER");
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> controller.payConfirmed("ORD-1", null)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> controller.payConfirmed("ORD-1", new ConfirmedPaymentRequest(null, "NONE"))).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> controller.payConfirmed("ORD-1", new ConfirmedPaymentRequest("12.30", null))).getCode());
        verifyNoInteractions(orders);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "", " ", "12", "12.3", "12.300", "012.30", "00.00",
            "+12.30", "-12.30", " 12.30", "12.30 ", "1e2", "10000000000.00", "12,30", "NaN"
    })
    void rejectsNonCanonicalAmounts(String amount) {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> ConfirmedPayment.parse(amount, "NONE")).getCode());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "", " ", "none", "NONE ", " NONE", "0", "-1", "+1",
            "01", "001", "1.0", " 1", "1 ", "9223372036854775808", "abc"
    })
    void rejectsNonCanonicalCouponIds(String couponId) {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> ConfirmedPayment.parse("12.30", couponId)).getCode());
    }

    @Test
    void parsesNoCouponToNullAndPositiveIntegerToLong() {
        ConfirmedPayment none = ConfirmedPayment.parse("0.01", "NONE");
        assertEquals(new BigDecimal("0.01"), none.payAmount());
        assertNull(none.couponId());

        ConfirmedPayment coupon = ConfirmedPayment.parse("5799.00", "501");
        assertEquals(new BigDecimal("5799.00"), coupon.payAmount());
        assertEquals(501L, coupon.couponId());
    }

    @Test
    void applyCouponDeclaresDedicatedScopedLocalInFlightSubmitOption() throws Exception {
        NoDuplicateSubmit apply = OrderController.class
                .getDeclaredMethod("applyCoupon", String.class, OrderApplyCouponDTO.class)
                .getAnnotation(NoDuplicateSubmit.class);
        assertNotNull(apply);
        assertTrue(apply.unlockOnFinish());
        assertTrue(apply.allowLocalInFlight());
        assertEquals("mall.order.coupon.local-inflight-submit", apply.localProperty());

        NoDuplicateSubmit payReceipt = OrderController.class
                .getDeclaredMethod("payWithReceipt", String.class, ConfirmedPaymentRequest.class)
                .getAnnotation(NoDuplicateSubmit.class);
        assertNotNull(payReceipt);
        assertTrue(payReceipt.unlockOnFinish());
        assertTrue(payReceipt.allowLocalInFlight());
        assertEquals("", payReceipt.localProperty());

        NoDuplicateSubmit cancel = OrderController.class
                .getDeclaredMethod("cancel", String.class)
                .getAnnotation(NoDuplicateSubmit.class);
        assertNotNull(cancel);
        assertFalse(cancel.allowLocalInFlight());
    }
}
