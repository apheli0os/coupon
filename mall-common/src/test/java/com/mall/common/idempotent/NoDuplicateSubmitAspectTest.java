package com.mall.common.idempotent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.metrics.BusinessMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.Signature;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.validation.BindingResult;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class NoDuplicateSubmitAspectTest {

    @AfterEach
    void tearDown() {
        UserContext.clear();
        RequestContextHolder.resetRequestAttributes();
    }

    static class TargetBean {

        @NoDuplicateSubmit(unlockOnFinish = true, allowLocalInFlight = true)
        public String receive(String arg) {
            return arg;
        }

        @NoDuplicateSubmit(lockSeconds = 3)
        public String lockedWindowMethod(String arg) {
            return "proxied:" + arg;
        }

        @NoDuplicateSubmit(unlockOnFinish = true)
        public String unlockAfterMethod(String arg) {
            return "unlocked:" + arg;
        }

        @NoDuplicateSubmit(unlockOnFinish = true, allowLocalInFlight = true, localProperty = "mall.test.scoped.local")
        public String scopedReceive(String arg) {
            return "scoped:" + arg;
        }
    }

    @SuppressWarnings("unchecked")
    private <T> ObjectProvider<T> providerOf(T instance) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(instance);
        return provider;
    }

    @Test
    void localGuardReleasesAfterFailureAndDoesNotBlockIndependentBuyersOrReplicas() throws Throwable {
        var registry = new SimpleMeterRegistry();
        var redis = mock(StringRedisTemplate.class);
        var first = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(null), providerOf(null));
        var peer = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(null), providerOf(null));
        first.configureInFlight(true, providerOf(registry));
        peer.configureInFlight(true, providerOf(registry));
        var annotation = TargetBean.class.getDeclaredMethod("receive", String.class).getAnnotation(NoDuplicateSubmit.class);
        var held = submission("same");
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        when(held.proceed()).thenAnswer(call -> {
            entered.countDown();
            assertTrue(resume.await(5, TimeUnit.SECONDS));
            throw new IllegalStateException("rollback");
        });
        var executor = Executors.newSingleThreadExecutor();
        try {
            var pending = executor.submit(() -> {
                UserContext.set(21L, "USER");
                try {
                    assertThrows(IllegalStateException.class, () -> first.around(held, annotation));
                } finally {
                    UserContext.clear();
                }
            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            UserContext.set(21L, "USER");
            var duplicate = assertThrows(BizException.class, () -> first.around(submission("same"), annotation));
            assertEquals(ResultCode.DUPLICATE_SUBMIT.getCode(), duplicate.getCode());
            assertEquals("other", first.around(submission("other"), annotation));
            assertEquals("same", peer.around(submission("same"), annotation));
            UserContext.set(22L, "USER");
            assertEquals("same", first.around(submission("same"), annotation));
            resume.countDown();
            pending.get(5, TimeUnit.SECONDS);
            UserContext.set(21L, "USER");
            assertEquals("same", first.around(submission("same"), annotation));
            assertEquals("same", first.around(submission("same"), annotation));
            assertEquals(6.0, registry.get("mall.submit.inflight.admitted").tag("scope", "local").counter().count());
            verifyNoInteractions(redis);
        } finally {
            resume.countDown();
            executor.shutdownNow();
            first.close();
            peer.close();
            registry.close();
        }
    }

    private ProceedingJoinPoint submission(String id) throws Throwable {
        var joinPoint = mock(ProceedingJoinPoint.class);
        var signature = mock(Signature.class);
        when(signature.toLongString()).thenReturn("TargetBean.receive");
        when(joinPoint.getSignature()).thenReturn(signature);
        when(joinPoint.getArgs()).thenReturn(new Object[]{id});
        when(joinPoint.proceed()).thenReturn(id);
        return joinPoint;
    }

    @Test
    void requiresBothExplicitOptIns() {
        var redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> ops = mock();
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(false);
        var aspect = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(null), providerOf(null));
        var factory = new AspectJProxyFactory(new TargetBean());
        factory.addAspect(aspect);
        TargetBean target = factory.getProxy();
        try {
            assertThrows(BizException.class, () -> target.receive("one"));
            aspect.configureInFlight(true, providerOf(null));
            assertThrows(BizException.class, () -> target.lockedWindowMethod("one"));
            assertThrows(BizException.class, () -> target.unlockAfterMethod("one"));
            assertEquals("one", target.receive("one"));
            verify(ops, times(3)).setIfAbsent(anyString(), anyString(), any(Duration.class));
        } finally {
            aspect.close();
        }
    }

    @Test
    void aopProxy_shouldRejectDuplicateAndRespectUnlockOnFinish() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock();
        when(redis.opsForValue()).thenReturn(valueOps);
        BusinessMetrics metrics = mock(BusinessMetrics.class);
        NoDuplicateSubmitAspect aspect = new NoDuplicateSubmitAspect(
                providerOf(redis), providerOf(metrics), providerOf(new ObjectMapper()));

        AspectJProxyFactory factory = new AspectJProxyFactory(new TargetBean());
        factory.addAspect(aspect);
        TargetBean proxy = factory.getProxy();

        UserContext.set(1001L, "USER");
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true, false);

        assertEquals("proxied:ORD-1", proxy.lockedWindowMethod("ORD-1"));
        verify(redis, never()).execute(any(RedisScript.class), anyList(), any());

        BizException dup = assertThrows(BizException.class, () -> proxy.lockedWindowMethod("ORD-1"));
        assertEquals(ResultCode.DUPLICATE_SUBMIT.getCode(), dup.getCode());
        verify(metrics).recordDuplicateSubmitRejected();

        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        assertEquals("unlocked:ORD-1", proxy.unlockAfterMethod("ORD-1"));
        verify(redis, org.mockito.Mockito.timeout(2000)).execute(any(RedisScript.class), anyList(), anyString());
    }

    @Test
    void stalledUnlockAndClosedWorkerCannotOverrideTheBusinessResult() throws Throwable {
        var redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> ops = mock();
        var metrics = mock(BusinessMetrics.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        var blocked = new java.util.concurrent.CountDownLatch(1);
        var aspect = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(metrics), providerOf(null));
        var factory = new AspectJProxyFactory(new TargetBean());
        factory.addAspect(aspect);
        TargetBean target = factory.getProxy();
        when(redis.execute(any(RedisScript.class), anyList(), any())).thenAnswer(call -> {
            blocked.await(3, java.util.concurrent.TimeUnit.SECONDS);
            return 1L;
        });
        try {
            assertEquals("unlocked:paid", target.unlockAfterMethod("paid"));
            verify(metrics).recordUnlockDeferred();
            aspect.close();
            assertEquals("unlocked:committed", target.unlockAfterMethod("committed"));
            verify(metrics).recordUnlockFailed();
        } finally {
            blocked.countDown();
            aspect.close();
        }
    }

    @Test
    void around_shouldPassThroughWhenRedisUnavailableAndUseActorFallbacks() throws Throwable {
        NoDuplicateSubmit windowAnno = TargetBean.class
                .getDeclaredMethod("lockedWindowMethod", String.class)
                .getAnnotation(NoDuplicateSubmit.class);
        ProceedingJoinPoint pjp = mock(ProceedingJoinPoint.class);
        Signature sig = mock(Signature.class);
        when(sig.toLongString()).thenReturn("public java.lang.String OrderController.cancel(java.lang.String)");
        when(pjp.getSignature()).thenReturn(sig);
        when(pjp.proceed()).thenReturn("bypassed");

        NoDuplicateSubmitAspect noRedisAspect = new NoDuplicateSubmitAspect(
                providerOf(null), providerOf(null), providerOf(null));
        assertEquals("bypassed", noRedisAspect.around(pjp, windowAnno));

        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock();
        when(redis.opsForValue()).thenReturn(valueOps);
        NoDuplicateSubmitAspect aspect = new NoDuplicateSubmitAspect(
                providerOf(redis), providerOf(null), providerOf(null));

        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new RuntimeException("redis timeout"));
        assertEquals("bypassed", aspect.around(pjp, windowAnno));

        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        MockHttpServletRequest xffRequest = new MockHttpServletRequest();
        xffRequest.addHeader("X-Forwarded-For", "203.0.113.9, 10.0.0.1");
        xffRequest.setRemoteAddr("10.0.0.5");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(xffRequest));
        BindingResult bindingResult = mock(BindingResult.class);
        when(pjp.getArgs()).thenReturn(new Object[]{xffRequest, bindingResult, LocalDateTime.of(2026, 11, 24, 10, 0)});
        when(pjp.proceed()).thenThrow(new IllegalStateException("boom"));
        when(redis.execute(any(RedisScript.class), anyList(), any())).thenThrow(new RuntimeException("redis down"));

        assertThrows(IllegalStateException.class, () -> aspect.around(pjp, windowAnno));
        verify(valueOps).setIfAbsent(startsWith("idempotent:submit:ip:203.0.113.9:"), anyString(), any(Duration.class));
        verify(redis, org.mockito.Mockito.timeout(2000)).execute(any(RedisScript.class), anyList(), any());

        MockHttpServletRequest headerUserRequest = new MockHttpServletRequest();
        headerUserRequest.addHeader(CommonConstant.USER_ID_HEADER, "8888");
        headerUserRequest.setRemoteAddr("10.0.0.7");
        RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(headerUserRequest));
        when(pjp.getArgs()).thenReturn(new Object[0]);
        doReturn("hdr-ok").when(pjp).proceed();
        assertEquals("hdr-ok", aspect.around(pjp, windowAnno));
        verify(valueOps).setIfAbsent(startsWith("idempotent:submit:ip:10.0.0.7:"), anyString(), any(Duration.class));

        RequestContextHolder.resetRequestAttributes();
        doReturn("anon-ok").when(pjp).proceed();
        assertEquals("anon-ok", aspect.around(pjp, windowAnno));
        verify(valueOps, times(2)).setIfAbsent(startsWith("idempotent:submit:anon:"), anyString(), any(Duration.class));
    }

    @Test
    void fastCryptoCachesProvidersAndMethodSignaturesWithIdenticalRedisKeys() {
        var registry = new SimpleMeterRegistry();
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock();
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true, true, false);
        BusinessMetrics metrics = mock(BusinessMetrics.class);
        ObjectMapper mapper = new ObjectMapper();
        ObjectProvider<StringRedisTemplate> redisProvider = providerOf(redis);
        ObjectProvider<BusinessMetrics> metricsProvider = providerOf(metrics);
        ObjectProvider<ObjectMapper> mapperProvider = providerOf(mapper);

        var baseline = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(metrics), providerOf(mapper));
        var fast = new NoDuplicateSubmitAspect(redisProvider, metricsProvider, mapperProvider);
        fast.configureInFlight(false, providerOf(registry));
        fast.configureFastCrypto(true);

        var baselineProxy = new AspectJProxyFactory(new TargetBean());
        baselineProxy.addAspect(baseline);
        TargetBean baselineTarget = baselineProxy.getProxy();

        var fastProxy = new AspectJProxyFactory(new TargetBean());
        fastProxy.addAspect(fast);
        TargetBean fastTarget = fastProxy.getProxy();

        UserContext.set(404L, "USER");
        try {
            assertEquals("proxied:ORD-9", baselineTarget.lockedWindowMethod("ORD-9"));
            assertEquals("proxied:ORD-9", fastTarget.lockedWindowMethod("ORD-9"));
            assertThrows(BizException.class, () -> fastTarget.lockedWindowMethod("ORD-9"));
            var keys = org.mockito.ArgumentCaptor.forClass(String.class);
            verify(valueOps, times(3)).setIfAbsent(keys.capture(), anyString(), any(Duration.class));
            assertEquals(keys.getAllValues().get(0), keys.getAllValues().get(1));
            assertEquals(keys.getAllValues().get(1), keys.getAllValues().get(2));
            verify(redisProvider, times(1)).getIfAvailable();
            verify(mapperProvider, times(1)).getIfAvailable();
            verify(metricsProvider, times(1)).getIfAvailable();
            assertEquals(1.0, registry.get("mall.submit.fast_crypto.enabled").gauge().value());
        } finally {
            baseline.close();
            fast.close();
            registry.close();
        }
    }

    @Test
    void scopedLocalPropertyControlsEndpointIndependentlyWithoutAffectingDefaultCounters() throws Throwable {
        var registry = new SimpleMeterRegistry();
        var redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> ops = mock();
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(true);
        var aspect = new NoDuplicateSubmitAspect(providerOf(redis), providerOf(null), providerOf(null));
        aspect.configureInFlight(true, providerOf(registry));
        var factory = new AspectJProxyFactory(new TargetBean());
        factory.addAspect(aspect);
        TargetBean target = factory.getProxy();
        UserContext.set(701L, "USER");
        try {
            assertEquals("scoped:no-env", target.scopedReceive("no-env"));
            verify(ops, times(1)).setIfAbsent(anyString(), anyString(), any(Duration.class));
            assertEquals(0.0, registry.get("mall.submit.inflight.admitted").tag("scope", "redis").counter().count());
            assertEquals(0.0, registry.get("mall.submit.scoped.admitted").tag("scope", "local").counter().count());

            aspect.configureEnvironment(providerOf((Environment) new MockEnvironment()));
            assertEquals("scoped:off", target.scopedReceive("off"));
            verify(ops, times(2)).setIfAbsent(anyString(), anyString(), any(Duration.class));
            assertEquals(0.0, registry.get("mall.submit.inflight.admitted").tag("scope", "redis").counter().count());
            assertEquals(0.0, registry.get("mall.submit.scoped.admitted").tag("scope", "local").counter().count());

            aspect.configureEnvironment(providerOf((Environment) new MockEnvironment()
                    .withProperty("mall.test.scoped.local", "true")));
            assertEquals("scoped:on", target.scopedReceive("on"));
            verify(ops, times(2)).setIfAbsent(anyString(), anyString(), any(Duration.class));
            assertEquals(1.0, registry.get("mall.submit.scoped.admitted").tag("scope", "local").counter().count());
            assertEquals(0.0, registry.get("mall.submit.inflight.admitted").tag("scope", "local").counter().count());

            var annotation = TargetBean.class.getDeclaredMethod("scopedReceive", String.class)
                    .getAnnotation(NoDuplicateSubmit.class);
            var held = submission("busy");
            var entered = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            when(held.proceed()).thenAnswer(call -> {
                entered.countDown();
                assertTrue(resume.await(5, TimeUnit.SECONDS));
                throw new IllegalStateException("fail");
            });
            var executor = Executors.newSingleThreadExecutor();
            try {
                var pending = executor.submit(() -> {
                    UserContext.set(701L, "USER");
                    try {
                        assertThrows(IllegalStateException.class, () -> aspect.around(held, annotation));
                    } finally {
                        UserContext.clear();
                    }
                });
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var duplicate = assertThrows(BizException.class, () -> aspect.around(submission("busy"), annotation));
                assertEquals(ResultCode.DUPLICATE_SUBMIT.getCode(), duplicate.getCode());
                resume.countDown();
                pending.get(5, TimeUnit.SECONDS);
                assertEquals("busy", aspect.around(submission("busy"), annotation));
                assertEquals(3.0, registry.get("mall.submit.scoped.admitted").tag("scope", "local").counter().count());
            } finally {
                resume.countDown();
                executor.shutdownNow();
            }
        } finally {
            aspect.close();
            registry.close();
        }
    }
}
