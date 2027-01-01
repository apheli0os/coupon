package com.mall.gateway.filter;

import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.RouteToRequestUrlFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class CommittedResultRouteTest {
    private static final String QUERY = "?activityId=1&orderId=O1&awaitCreation=true&resultVersion=2";
    private static final String PATH = "/api/seckill/result";
    private final CommittedResultRoute selector = new CommittedResultRoute();

    @Test
    void changesOnlyTheLookupServiceAndKeepsTheReadRoute() {
        assertEquals(RouteToRequestUrlFilter.ROUTE_TO_URL_FILTER_ORDER + 1, selector.getOrder());
        String path = PATH + QUERY;
        assertEquals("lb://mall-order-service" + path, route("seckill-read-route", path, true));
        assertEquals("lb://mall-seckill-query" + path, route("seckill-buy-route", path, true));
        assertEquals("lb://mall-seckill-query" + path, route("seckill-read-route", path, false));
        for (String target : new String[] {PATH, PATH + QUERY.replace("&resultVersion=2", ""),
                PATH + QUERY.replace("true", "false"), PATH + QUERY.replace("orderId=O1&", ""),
                PATH + QUERY + "&activityId=2", "/api/seckill/1/receipt" + QUERY}) {
            assertEquals("lb://mall-seckill-query" + target, route("seckill-read-route", target, true));
        }
    }

    private String route(String id, String target, boolean get) {
        var exchange = MockServerWebExchange.from(get ? MockServerHttpRequest.get(target).build()
                : MockServerHttpRequest.post(target).build());
        var original = Route.async().id(id).uri("lb://mall-seckill-query").predicate(ignored -> true).build();
        exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR, original);
        exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR, URI.create("lb://mall-seckill-query" + target));
        selector.filter(exchange, current -> Mono.empty()).block();
        assertSame(original, exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR));
        URI destination = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR);
        return destination.toString();
    }
}
