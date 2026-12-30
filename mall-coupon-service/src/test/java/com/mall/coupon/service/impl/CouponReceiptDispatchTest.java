package com.mall.coupon.service.impl;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.common.interceptor.UserContextInterceptor;
import com.mall.common.util.JwtUtil;
import com.mall.coupon.controller.CouponController;
import com.mall.coupon.controller.CouponDeliveryController;
import com.mall.coupon.domain.model.CouponIssue;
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
    void readyReceiptUsesOneSubmissionWithOrWithoutAsyncDispatch() throws Exception {
        var issue = new CouponIssue(7, 41, 23, null, "action", 1, "{}", "test", 0, true);
        when(batcher.accept(eq(41L), eq(23L), eq("action"), any()))
                .thenReturn(new CouponIssueLedger.Acceptance(issue, false));
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(false);

        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(meters);
            var ordinary = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION))
                    .andExpect(request().asyncNotStarted());
            expectDelivered(ordinary);
            assertEquals(DispatcherType.REQUEST, ordinary.andReturn().getRequest().getDispatcherType());
            verify(jwt).parseClaims(AUTHORIZATION);
            verify(redis).hasKey(BLACKLIST_KEY);
            verify(batcher).accept(eq(41L), eq(23L), eq("action"), any());

            var awaiting = mvc.perform(post(PATH).header("Idempotency-Key", "action").header(JwtUtil.HEADER, AUTHORIZATION)
                            .param("awaitDelivery", "true"))
                    .andExpect(request().asyncStarted()).andReturn();
            assertEquals(DispatcherType.REQUEST, awaiting.getRequest().getDispatcherType());
            verify(jwt, times(2)).parseClaims(AUTHORIZATION);
            verify(redis, times(2)).hasKey(BLACKLIST_KEY);
            verify(batcher, times(2)).accept(eq(41L), eq(23L), eq("action"), any());

            var dispatched = mvc.perform(asyncDispatch(awaiting));
            expectDelivered(dispatched);
            assertEquals(DispatcherType.ASYNC, dispatched.andReturn().getRequest().getDispatcherType());
            verify(jwt, times(3)).parseClaims(AUTHORIZATION);
            verify(redis, times(3)).hasKey(BLACKLIST_KEY);
            verify(batcher, times(2)).accept(eq(41L), eq(23L), eq("action"), any());
        } finally {
            meters.close();
        }
    }

    @Test
    void ordinaryReceiptRejectsRevokedAndAnonymousRequestsBeforeAdmission() throws Exception {
        when(redis.hasKey(BLACKLIST_KEY)).thenReturn(true);
        var meters = new SimpleMeterRegistry();
        try {
            var mvc = mvc(meters);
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

    private MockMvc mvc(SimpleMeterRegistry meters) {
        Claims claims = mock();
        when(claims.get("userId")).thenReturn(23L);
        when(claims.getId()).thenReturn("receipt-test");
        when(jwt.parseClaims(AUTHORIZATION)).thenReturn(claims);
        ObjectProvider<StringRedisTemplate> provider = mock();
        when(provider.getIfAvailable()).thenReturn(redis);
        var internalKey = new InternalServiceKey("service-test-key", new MockEnvironment());
        return MockMvcBuilders.standaloneSetup(new CouponController(mock(CouponService.class), requests),
                        new CouponDeliveryController(requests, new CouponDeliverySignals(meters, 2, 5000L)))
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
