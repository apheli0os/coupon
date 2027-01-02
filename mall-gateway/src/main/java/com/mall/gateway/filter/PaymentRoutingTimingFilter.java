package com.mall.gateway.filter;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
@ConditionalOnProperty(name = "mall.gateway.payment-observation.enabled", havingValue = "true")
final class PaymentRoutingTimingFilter implements GlobalFilter, Ordered {

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE - 1;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (!PaymentGatewayTiming.isPaymentRoute(exchange)) {
            return chain.filter(exchange);
        }
        return Mono.defer(() -> {
            PaymentGatewayTiming.routed(exchange);
            return chain.filter(exchange);
        });
    }
}
