package com.mall.gateway.filter;

import com.mall.gateway.config.SeckillQueryLoadBalancer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.RouteToRequestUrlFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.List;

@Component
@ConditionalOnProperty(name = "mall.gateway.committed-result.enabled", havingValue = "true")
final class CommittedResultRoute implements GlobalFilter, Ordered {
    @Override
    public int getOrder() {
        return RouteToRequestUrlFilter.ROUTE_TO_URL_FILTER_ORDER + 1;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        URI target = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR);
        if (route != null && "seckill-read-route".equals(route.getId())
                && target != null && "lb".equals(target.getScheme()) && SeckillQueryLoadBalancer.CLIENT.equals(target.getHost())
                && HttpMethod.GET.equals(exchange.getRequest().getMethod()) && "/api/seckill/result".equals(target.getRawPath())) {
            var params = exchange.getRequest().getQueryParams();
            if (List.of("2").equals(params.get("resultVersion")) && List.of("true").equals(params.get("awaitCreation"))
                    && params.getOrDefault("orderId", List.of()).size() == 1
                    && params.getOrDefault("activityId", List.of()).size() == 1) {
                URI selected = UriComponentsBuilder.fromUri(target).host("mall-order-service").build(true).toUri();
                exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR, selected);
            }
        }
        return chain.filter(exchange);
    }
}
