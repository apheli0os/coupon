package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponDeliverySignals;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyAdvice;

import java.util.List;
import java.util.Map;

@RestControllerAdvice(assignableTypes = CouponDeliveryController.class)
@Profile("redis-wallet-trial")
@ConditionalOnProperty(
        name = {"mall.coupon.issue.await-delivery", "mall.coupon.issue.refresh-pending-response"},
        havingValue = "true")
public final class CouponPendingReceiptAdvice implements ResponseBodyAdvice<Object> {
    public static final String CHECKED_METRIC = "mall.coupon.issue.receipt.refresh.checked";
    public static final String DELIVERED_METRIC = "mall.coupon.issue.receipt.refresh.delivered";

    private final CouponDeliverySignals signals;
    private final Counter checked;
    private final Counter delivered;

    public CouponPendingReceiptAdvice(CouponDeliverySignals signals, MeterRegistry meters) {
        this.signals = signals;
        this.checked = meters.counter(CHECKED_METRIC);
        this.delivered = meters.counter(DELIVERED_METRIC);
    }

    @Override
    public boolean supports(MethodParameter returnType, Class<? extends HttpMessageConverter<?>> converterType) {
        var method = returnType.getMethod();
        return CouponDeliveryController.class.equals(returnType.getContainingClass())
                && method != null && "request".equals(method.getName());
    }

    @Override
    public Object beforeBodyWrite(Object body, MethodParameter returnType, MediaType selectedContentType,
                                  Class<? extends HttpMessageConverter<?>> selectedConverterType,
                                  ServerHttpRequest request, ServerHttpResponse response) {
        if (!(body instanceof R<?> envelope)
                || !envelope.isSuccess()
                || !(envelope.getData() instanceof CouponClaimReceipt receipt)
                || receipt.state() != CouponClaimReceipt.State.PENDING
                || receipt.refusalCode() != null) {
            return body;
        }
        if (receipt.claimId() == null || !receipt.claimId().equals(receipt.userCouponId())) {
            return body;
        }
        long claimId = parsePositive(receipt.claimId());
        Long buyer = UserContext.get();
        if (claimId <= 0L || buyer == null || buyer <= 0L || !(request instanceof ServletServerHttpRequest servletRequest)) {
            return body;
        }
        long templateId = templateId(servletRequest.getServletRequest());
        String requestKey = idempotencyKey(request);
        if (templateId <= 0L || requestKey == null) {
            return body;
        }
        count(checked);
        if (signals.confirmed(templateId, buyer, claimId, requestKey)) {
            count(delivered);
            return R.ok(CouponClaimReceipt.of(claimId, true));
        }
        return body;
    }

    private static long templateId(HttpServletRequest request) {
        Object attribute = request.getAttribute(HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE);
        if (!(attribute instanceof Map<?, ?> variables)) {
            return -1L;
        }
        Object value = variables.get("templateId");
        return value instanceof String text ? parsePositive(text) : -1L;
    }

    private static String idempotencyKey(ServerHttpRequest request) {
        List<String> keys = request.getHeaders().get("Idempotency-Key");
        if (keys == null || keys.size() != 1) {
            return null;
        }
        String key = keys.get(0);
        return key == null || key.isBlank() ? null : key;
    }

    private static long parsePositive(String value) {
        try {
            long id = Long.parseLong(value);
            return id > 0 && Long.toString(id).equals(value) ? id : -1L;
        } catch (NumberFormatException ignored) {
            return -1L;
        }
    }

    private static void count(Counter counter) {
        try {
            counter.increment();
        } catch (RuntimeException ignored) {
        }
    }
}
