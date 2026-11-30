package com.mall.coupon.config;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import feign.RequestTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.env.MockEnvironment;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class InternalFeignRequestInterceptorTest {

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    @Test
    void apply_shouldAttachConfiguredInternalKeyAndTraceHeader() {
        MDC.put(CommonConstant.MDC_TRACE_ID, "trace-coupon-1");
        var internalKey = new InternalServiceKey("secret-1", new MockEnvironment());
        var interceptor = new InternalFeignRequestInterceptor(internalKey);
        RequestTemplate template = new RequestTemplate();
        interceptor.apply(template);
        assertEquals(List.of("secret-1"), List.copyOf(template.headers().get(CommonConstant.INTERNAL_AUTH_HEADER)));
        assertEquals(List.of("trace-coupon-1"), List.copyOf(template.headers().get(CommonConstant.TRACE_ID_HEADER)));
    }
}
