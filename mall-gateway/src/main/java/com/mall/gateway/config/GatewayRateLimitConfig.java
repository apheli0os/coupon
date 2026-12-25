package com.mall.gateway.config;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.util.HexFormat;
import java.util.regex.Pattern;

@Configuration
public class GatewayRateLimitConfig {

    private static final Pattern ROUTE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");

    public static String userBudget(String routeId, long userId) {
        return "v2:" + routeId + ":user:" + userId;
    }

    @Bean
    public KeyResolver userKeyResolver() {
        return exchange -> {
            Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
            if (route == null || route.getId() == null || !ROUTE_ID.matcher(route.getId()).matches()) {
                return Mono.error(new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Missing or invalid rate-limit route"));
            }
            String prefix = "v2:" + route.getId();
            String userId = exchange.getRequest().getHeaders().getFirst("X-User-Id");
            if (userId != null && !userId.isBlank()) {
                try {
                    return Mono.just(userBudget(route.getId(), Long.parseLong(userId)));
                } catch (NumberFormatException invalidUser) {
                    return Mono.error(new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid rate-limit identity"));
                }
            }
            InetSocketAddress peer = exchange.getRequest().getRemoteAddress();
            String address = peer == null || peer.getAddress() == null ? "unknown"
                    : HexFormat.of().formatHex(peer.getAddress().getAddress());
            return Mono.just(prefix + ":ip:" + address);
        };
    }
}
