package com.mall.coupon.service.impl;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.common.interceptor.UserContextInterceptor;
import com.mall.common.util.JwtUtil;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.controller.CouponDeliveryController;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.CouponService;
import io.jsonwebtoken.Claims;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.DispatcherType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CouponReceiptDispatchTest {
    private static final String PATH = "/api/coupon/claim/41/requests";
    private static final String AUTHORIZATION = "Bearer test-token";
    private static final String BLACKLIST_KEY = RedisKey.jwtBlacklist("receipt-test");

    private final JwtUtil jwt = mock();
    private final StringRedisTemplate redis = mock();
    private final CouponIssueBatcher batcher = mock();
    private final CouponIssueRequests requests = new CouponIssueRequests(mock(), mock(), mock(), mock(), mock(), batcher);

    @Test
    void readyReceiptAuthenticatesAndSubmitsOnceInBothModes() throws Exception {
        var issue = new CouponIssue(7, 41, 23, null, "action", 1, "{}", "test", 0, true);
        when(batcher.accept(eq(41L), eq(23L), eq("action"), any()))
                .thenReturn(new CouponIssueLedger.Acceptance(issue, false));
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(false);

        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(new CouponDeliverySignals(meters, 2, 5000L));
            var ordinary = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION))
                    .andExpect(request().asyncNotStarted());
            expectDelivered(ordinary);
            assertEquals(DispatcherType.REQUEST, ordinary.andReturn().getRequest().getDispatcherType());
            verify(jwt).parseClaims(AUTHORIZATION);
            verify(redis).hasKey(BLACKLIST_KEY);
            verify(batcher).accept(eq(41L), eq(23L), eq("action"), any());

            var awaiting = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION)
                            .param("awaitDelivery", "true"))
                    .andExpect(request().asyncNotStarted());
            expectDelivered(awaiting);
            assertEquals(DispatcherType.REQUEST, awaiting.andReturn().getRequest().getDispatcherType());
            verify(jwt, times(2)).parseClaims(AUTHORIZATION);
            verify(redis, times(2)).hasKey(BLACKLIST_KEY);
            verify(batcher, times(2)).accept(eq(41L), eq(23L), eq("action"), any());
            assertEquals(1, meters.get("mall.coupon.issue.receipt").tag("outcome", "direct").counter().count());
        } finally {
            meters.close();
        }
    }

    @Test
    void immediateRedisDecisionsDoNotRedispatchOrRepeatAuthentication() throws Exception {
        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(new CouponDeliverySignals(meters, 2, 5000L));
            when(redis.hasKey(BLACKLIST_KEY)).thenReturn(false);
            var results = List.of(CouponClaimReceipt.rejected(1005), CouponClaimReceipt.unknown(),
                    CouponClaimReceipt.expiredUndelivered(7));
            for (var result : results) {
                var key = result.state().name();
                var issue = new CouponIssue(result.claimId() == null ? 0 : 7, 41, 23, null, key, 0, null, "test", 0, false);
                when(batcher.accept(eq(41L), eq(23L), eq(key), any()))
                        .thenReturn(new CouponIssueLedger.Acceptance(issue, false, null, result));
                mvc.perform(post(PATH).header("Idempotency-Key", key).header(JwtUtil.HEADER, AUTHORIZATION)
                                .param("awaitDelivery", "true"))
                        .andExpect(request().asyncNotStarted())
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.data.state").value(key));
                verify(batcher).accept(eq(41L), eq(23L), eq(key), any());
            }
            verify(jwt, times(results.size())).parseClaims(AUTHORIZATION);
            verify(redis, times(results.size())).hasKey(BLACKLIST_KEY);
        } finally {
            meters.close();
        }
    }

    @Test
    void pendingReceiptAuthenticatesAgainOnDispatchWithoutResubmitting() throws Exception {
        var pending = new CouponIssue(7, 41, 23, null, "action", 1, "{}", "test", 0, false);
        when(batcher.accept(eq(41L), eq(23L), eq("action"), any()))
                .thenReturn(new CouponIssueLedger.Acceptance(pending, false));
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(false);

        var meters = new SimpleMeterRegistry();
        try {
            var signals = new CouponDeliverySignals(meters, 2, 5000L);
            var mvc = mvc(signals);
            var awaiting = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION)
                            .param("awaitDelivery", "true"))
                    .andExpect(request().asyncStarted()).andReturn();
            assertEquals(DispatcherType.REQUEST, awaiting.getRequest().getDispatcherType());
            verify(jwt).parseClaims(AUTHORIZATION);
            verify(redis).hasKey(BLACKLIST_KEY);
            verify(batcher).accept(eq(41L), eq(23L), eq("action"), any());

            signals.afterConfirmation(List.of(pending), 1);
            var dispatched = mvc.perform(asyncDispatch(awaiting));
            expectDelivered(dispatched);
            assertEquals(DispatcherType.ASYNC, dispatched.andReturn().getRequest().getDispatcherType());
            verify(jwt, times(2)).parseClaims(AUTHORIZATION);
            verify(redis, times(2)).hasKey(BLACKLIST_KEY);
            verify(batcher).accept(eq(41L), eq(23L), eq("action"), any());
        } finally {
            meters.close();
        }
    }

    @Test
    void readyAsynchronousAdmissionStillAuthenticatesAgainOnDispatch() throws Exception {
        var delivered = new CouponIssue(7, 41, 23, null, "action", 1, "{}", "test", 0, true);
        when(batcher.asynchronous()).thenReturn(true);
        when(batcher.submit(eq(41L), eq(23L), eq("action"), any()))
                .thenReturn(CompletableFuture.completedFuture(new CouponIssueLedger.Acceptance(delivered, false)));
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(false);

        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(new CouponDeliverySignals(meters, 2, 5000L));
            var awaiting = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION)
                            .param("awaitDelivery", "true"))
                    .andExpect(request().asyncStarted()).andReturn();
            verify(redis).hasKey(BLACKLIST_KEY);
            expectDelivered(mvc.perform(asyncDispatch(awaiting)));
            verify(jwt, times(2)).parseClaims(AUTHORIZATION);
            verify(redis, times(2)).hasKey(BLACKLIST_KEY);
            verify(batcher).submit(eq(41L), eq(23L), eq("action"), any());
        } finally {
            meters.close();
        }
    }

    @Test
    void ordinaryReceiptRejectsRevokedAndAnonymousRequestsBeforeAdmission() throws Exception {
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(true);
        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(new CouponDeliverySignals(meters, 2, 5000L));
            mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.code").value(401));
            mvc.perform(post(PATH).header("Idempotency-Key", "action"))
                    .andExpect(jsonPath("$.code").value(401));
        } finally {
            meters.close();
        }
        verify(redis).hasKey(BLACKLIST_KEY);
        verifyNoMoreInteractions(redis);
        verifyNoInteractions(batcher);
    }

    private MockMvc mvc(CouponDeliverySignals signals) {
        Claims claims = mock();
        when(claims.get("userId")).thenReturn(23L);
        when(claims.getId()).thenReturn("receipt-test");
        when(jwt.parseClaims(AUTHORIZATION)).thenReturn(claims);
        ObjectProvider<StringRedisTemplate> provider = mock();
        when(provider.getIfAvailable()).thenReturn(redis);
        var internalKey = new InternalServiceKey("service-test-key", new MockEnvironment());
        return MockMvcBuilders.standaloneSetup(new CouponController(mock(CouponService.class), requests),
                        new CouponDeliveryController(requests, signals))
                .defaultRequest(post("/").accept("application/json"))
                .setControllerAdvice(new GlobalExceptionHandler())
                .addInterceptors(new UserContextInterceptor(jwt, internalKey, provider))
                .build();
    }

    private static void expectDelivered(ResultActions response) throws Exception {
        response.andExpect(status().isOk())
                .andExpect(jsonPath("$.data.claimId").value("7"))
                .andExpect(jsonPath("$.data.userCouponId").value("7"))
                .andExpect(jsonPath("$.data.state").value("DELIVERED"));
    }
}
