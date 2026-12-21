package com.mall.common.trace;

import feign.Request;
import feign.micrometer.FeignContext;
import feign.micrometer.FeignObservationConvention;
import io.micrometer.common.KeyValues;

final class InternalFeignObservationConvention implements FeignObservationConvention {
    @Override
    public String getName() {
        return "mall.internal.http";
    }

    @Override
    public String getContextualName(FeignContext context) {
        Request request = context.getCarrier();
        return request == null ? "other unknown" : destination(request) + " " + operation(request);
    }

    @Override
    public KeyValues getLowCardinalityKeyValues(FeignContext context) {
        Request request = context.getCarrier();
        var response = context.getResponse();
        int status = response == null ? 0 : response.status();
        return KeyValues.of("destination", request == null ? "other" : destination(request),
                "operation", request == null ? "unknown" : operation(request),
                "method", request == null ? "unknown" : request.httpMethod().name(),
                "status", status >= 100 && status < 600 ? Integer.toString(status) : "none");
    }

    static String destination(Request request) {
        var template = request.requestTemplate();
        var target = template == null ? null : template.feignTarget();
        if (target == null) {
            return "other";
        }
        String name = target.name();
        return switch (name == null ? "" : name) {
            case "mall-order-service", "mall-seckill-service", "mall-coupon-service" -> name;
            default -> "other";
        };
    }

    static String operation(Request request) {
        var template = request.requestTemplate();
        var metadata = template == null ? null : template.methodMetadata();
        var method = metadata == null ? null : metadata.method();
        return method == null ? "unknown" : method.getName();
    }
}
