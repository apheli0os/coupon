package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.controller.CouponDeliveryController;
import com.mall.coupon.controller.CouponPendingReceiptAdvice;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.CouponService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.HandlerMapping;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CouponPendingReceiptAdviceTest {
    private static final LocalDateTime ALLOCATED_AT = LocalDateTime.of(2026, 1, 1, 0, 0);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CouponIssueRequests requests = mock();
    private final CouponClaimReceipt pending = CouponClaimReceipt.of(7, false);
    private final CouponClaimReceipt delivered = CouponClaimReceipt.of(7, true);

    @AfterEach
    void tearDown() {
        UserContext.clear();
        meters.close();
    }

    @Test
    void refreshesTimedOutPendingReceiptBeforeSerializationWithoutAffectingOrdinaryPathOrDisabledMode() throws Exception {
        var signals = new CouponDeliverySignals(meters, 2, 1L);
        var advice = new CouponPendingReceiptAdvice(signals, meters);
        var ordinary = new CouponController(mock(CouponService.class), requests);
        var delivery = new CouponDeliveryController(requests, signals);
        var mvc = MockMvcBuilders.standaloneSetup(ordinary, delivery).setControllerAdvice(advice).build();
        String path = "/api/coupon/claim/41/requests";
        UserContext.set(23L);
        when(requests.accept(41, "issue-23")).thenReturn(pending);

        var response = mvc.perform(post(path).accept("application/json")
                        .param("awaitDelivery", "true")
                        .param("receiptVersion", "2")
                        .header("Idempotency-Key", "issue-23"))
                .andExpect(request().asyncStarted())
                .andReturn();
        assertEquals(pending, ((R<?>) response.getAsyncResult(2000)).getData());

        signals.afterWalletCommit(41, List.of(new RedisCouponGrants.Grant(23, "issue-23", 7, ALLOCATED_AT)));
        mvc.perform(asyncDispatch(response))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.state").value("DELIVERED"))
                .andExpect(jsonPath("$.data.claimId").value("7"))
                .andExpect(jsonPath("$.data.userCouponId").value("7"));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .untilAsserted(() -> assertEquals(1.0, meters.get("mall.coupon.issue.receipt").tag("outcome", "timeout").counter().count()));

        mvc.perform(post(path).accept("application/json").header("Idempotency-Key", "issue-23"))
                .andExpect(status().isOk())
                .andExpect(request().asyncNotStarted())
                .andExpect(jsonPath("$.data.state").value("PENDING"));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));

        var disabledMeters = new SimpleMeterRegistry();
        try {
            var disabledSignals = new CouponDeliverySignals(disabledMeters, 2, 1L);
            var disabledMvc = MockMvcBuilders.standaloneSetup(new CouponDeliveryController(requests, disabledSignals)).build();
            var raw = disabledMvc.perform(post(path).accept("application/json")
                            .param("awaitDelivery", "true")
                            .param("receiptVersion", "2")
                            .header("Idempotency-Key", "issue-23"))
                    .andExpect(request().asyncStarted())
                    .andReturn();
            assertEquals(pending, ((R<?>) raw.getAsyncResult(2000)).getData());
            disabledSignals.afterWalletCommit(41, List.of(new RedisCouponGrants.Grant(23, "issue-23", 7, ALLOCATED_AT)));
            disabledMvc.perform(asyncDispatch(raw))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.state").value("PENDING"));
            assertNull(disabledMeters.find(CouponPendingReceiptAdvice.CHECKED_METRIC).counter());
            assertNull(disabledMeters.find(CouponPendingReceiptAdvice.DELIVERED_METRIC).counter());
        } finally {
            disabledMeters.close();
        }
    }

    @Test
    void rejectsMismatchedIdentitiesInvalidReceiptsMissingContextAndExpiredCommitments() throws Exception {
        var now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
        var signals = new CouponDeliverySignals(meters, 2, 100L, 0, now::get);
        var advice = new CouponPendingReceiptAdvice(signals, meters);
        var method = new MethodParameter(
                CouponDeliveryController.class.getMethod("request", long.class, String.class, String.class), -1);
        signals.afterWalletCommit(41, List.of(new RedisCouponGrants.Grant(23, "issue-23", 7, ALLOCATED_AT)));

        R<CouponClaimReceipt> pendingBody = R.ok(pending);
        UserContext.set(24L);
        assertSame(pendingBody, invoke(advice, method, pendingBody, "41", "issue-23"));
        UserContext.set(23L);
        assertSame(pendingBody, invoke(advice, method, pendingBody, "42", "issue-23"));
        assertSame(pendingBody, invoke(advice, method, pendingBody, "41", "other-key"));
        R<CouponClaimReceipt> wrongClaim = R.ok(CouponClaimReceipt.of(8, false));
        assertSame(wrongClaim, invoke(advice, method, wrongClaim, "41", "issue-23"));
        R<CouponClaimReceipt> uncommitted = R.ok(CouponClaimReceipt.of(9, false));
        assertSame(uncommitted, invoke(advice, method, uncommitted, "41", "issue-9"));
        assertEquals(5.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(0.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));

        for (Object ignoredBody : List.of(
                R.ok(CouponClaimReceipt.unknown()),
                R.ok(CouponClaimReceipt.rejected(1005)),
                R.ok(CouponClaimReceipt.expiredUndelivered(7)),
                R.fail(500, "failed"),
                R.ok(delivered),
                R.ok(new CouponClaimReceipt("7", "8", CouponClaimReceipt.State.PENDING)),
                R.ok(new CouponClaimReceipt("07", "07", CouponClaimReceipt.State.PENDING)),
                R.ok(new CouponClaimReceipt("x", "x", CouponClaimReceipt.State.PENDING)),
                R.ok(new CouponClaimReceipt("7", "7", CouponClaimReceipt.State.PENDING, 1005)),
                R.ok("plain"))) {
            assertSame(ignoredBody, invoke(advice, method, ignoredBody, "41", "issue-23"));
        }
        assertSame(pendingBody, invoke(advice, method, pendingBody, null, "issue-23"));
        assertSame(pendingBody, invoke(advice, method, pendingBody, "041", "issue-23"));
        assertSame(pendingBody, invoke(advice, method, pendingBody, "41", null));
        UserContext.clear();
        assertSame(pendingBody, invoke(advice, method, pendingBody, "41", "issue-23"));
        assertEquals(5.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(0.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));

        UserContext.set(23L);
        var refreshed = (R<?>) invoke(advice, method, pendingBody, "41", "issue-23");
        assertEquals(delivered, refreshed.getData());
        assertEquals(6.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));

        now.addAndGet(TimeUnit.SECONDS.toNanos(3));
        assertSame(pendingBody, invoke(advice, method, pendingBody, "41", "issue-23"));
        assertEquals(7.0, counter(CouponPendingReceiptAdvice.CHECKED_METRIC));
        assertEquals(1.0, counter(CouponPendingReceiptAdvice.DELIVERED_METRIC));
    }

    @Test
    void adviceIsRestrictedToTrialProfileOptInPropertiesAndDeliveryEndpoint() throws Exception {
        var adviceAnnotation = CouponPendingReceiptAdvice.class.getAnnotation(RestControllerAdvice.class);
        assertArrayEquals(new Class<?>[]{CouponDeliveryController.class}, adviceAnnotation.assignableTypes());
        var profile = CouponPendingReceiptAdvice.class.getAnnotation(Profile.class);
        assertArrayEquals(new String[]{"redis-wallet-trial"}, profile.value());
        var property = CouponPendingReceiptAdvice.class.getAnnotation(ConditionalOnProperty.class);
        assertArrayEquals(
                new String[]{"mall.coupon.issue.await-delivery", "mall.coupon.issue.refresh-pending-response"},
                property.name());
        assertEquals("true", property.havingValue());
        assertFalse(property.matchIfMissing());

        var advice = new CouponPendingReceiptAdvice(new CouponDeliverySignals(meters), meters);
        var waitingMethod = new MethodParameter(
                CouponDeliveryController.class.getMethod("request", long.class, String.class, String.class), -1);
        var ordinaryMethod = new MethodParameter(
                CouponController.class.getMethod("requestCoupon", Long.class, String.class, String.class), -1);
        assertTrue(advice.supports(waitingMethod, MappingJackson2HttpMessageConverter.class));
        assertFalse(advice.supports(ordinaryMethod, MappingJackson2HttpMessageConverter.class));
    }

    private Object invoke(CouponPendingReceiptAdvice advice, MethodParameter method, Object body,
                          String templateId, String requestKey) {
        var servletRequest = new MockHttpServletRequest("POST", "/api/coupon/claim/41/requests");
        if (templateId != null) {
            servletRequest.setAttribute(HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE, Map.of("templateId", templateId));
        }
        if (requestKey != null) {
            servletRequest.addHeader("Idempotency-Key", requestKey);
        }
        return advice.beforeBodyWrite(
                body,
                method,
                MediaType.APPLICATION_JSON,
                MappingJackson2HttpMessageConverter.class,
                new ServletServerHttpRequest(servletRequest),
                new ServletServerHttpResponse(new MockHttpServletResponse()));
    }

    private double counter(String name) {
        return meters.get(name).counter().count();
    }
}
