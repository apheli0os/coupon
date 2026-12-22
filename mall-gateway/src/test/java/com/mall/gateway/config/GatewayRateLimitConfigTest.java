package com.mall.gateway.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.RequestRateLimiterGatewayFilterFactory;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GatewayRateLimitConfigTest {
    private final KeyResolver resolver = new GatewayRateLimitConfig().userKeyResolver();

    @Test
    void eachConfiguredRateLimitedRouteHasItsOwnUserBudget() {
        var routes = List.of("coupon-claim-route", "coupon-expedite-route", "coupon-route", "seckill-buy-route",
                "seckill-route", "order-confirmed-pay-route", "order-route");
        long keys = routes.stream().map(route -> resolve(route, "/same/path", "42", null)).distinct().count();
        assertEquals(routes.size(), keys);
    }

    @Test
    void checkoutWritesHaveDedicatedBudgetsAndBreakersBeforeWildcardRoutes() throws Exception {
        var yaml = new YamlPropertySourceLoader().load("gateway", new ClassPathResource("application.yml")).get(0);
        record DedicatedRoute(int index, String name, String path, String breaker, int breakerFilterIndex,
                              String next, int nextBreakerFilterIndex, int rate, int burst) { }
        for (var route : List.of(
                new DedicatedRoute(1, "coupon-expedite-route", "/api/coupon/claim/*/expedite",
                        "couponExpediteCb", 1, "coupon-claim-route", 2, 3, 6),
                new DedicatedRoute(7, "order-confirmed-pay-route", "/api/orders/*/pay-confirmed",
                        "orderConfirmedPayCb", 2, "order-route", 2, 100, 200))) {
            String root = "spring.cloud.gateway.routes[" + route.index() + "]";
            String next = "spring.cloud.gateway.routes[" + (route.index() + 1) + "]";
            assertEquals(route.name(), yaml.getProperty(root + ".id"));
            assertEquals(route.next(), yaml.getProperty(next + ".id"));
            assertEquals(yaml.getProperty(next + ".uri"), yaml.getProperty(root + ".uri"));
            assertEquals("Path=" + route.path(), yaml.getProperty(root + ".predicates[0]"));
            assertEquals("Method=POST", yaml.getProperty(root + ".predicates[1]"));
            assertEquals("RequestRateLimiter", yaml.getProperty(root + ".filters[0].name"));
            String args = root + ".filters[0].args.";
            assertEquals("#{@userKeyResolver}", yaml.getProperty(args + "key-resolver"));
            assertEquals(route.rate(), yaml.getProperty(args + "redis-rate-limiter.replenishRate"));
            assertEquals(route.burst(), yaml.getProperty(args + "redis-rate-limiter.burstCapacity"));
            String breakerFilter = root + ".filters[" + route.breakerFilterIndex() + "]";
            String nextBreakerFilter = next + ".filters[" + route.nextBreakerFilterIndex() + "]";
            assertEquals("CircuitBreaker", yaml.getProperty(breakerFilter + ".name"));
            assertEquals(route.breaker(), yaml.getProperty(breakerFilter + ".args.name"));
            assertNotEquals(route.breaker(), yaml.getProperty(nextBreakerFilter + ".args.name"));
        }
    }

    @Test
    void bothGatewaysShareOneBuyKeyForAllActivitiesAndIdempotencyKeysOfAUser() {
        var first = exchange("seckill-buy-route", "/api/seckill/21/buy", "42", new InetSocketAddress("127.0.0.1", 39120));
        var second = exchange("seckill-buy-route", "/api/seckill/123456789/buy?attempt=2", "42", new InetSocketAddress("127.0.0.2", 39121))
                .mutate().request(request -> request.header("Idempotency-Key", "second-attempt")).build();
        String expected = resolver.resolve(first).block();
        assertEquals("v2:seckill-buy-route:user:42", expected);
        assertEquals(expected, new GatewayRateLimitConfig().userKeyResolver().resolve(second).block());
    }

    @Test
    void gatewayFilterKeepsOrderReadsAvailableWhenTheBuyBucketIsDepletedOnAnotherGateway() {
        var script = new DefaultRedisScript<List<Long>>();
        Set<List<String>> spent = new HashSet<>();
        var storage = new ReactiveStringRedisTemplate(new LettuceConnectionFactory()) {
            @Override
            @SuppressWarnings("unchecked")
            public <T> Flux<T> execute(RedisScript<T> redisScript, List<String> keys, List<?> args) {
                assertEquals(script, redisScript);
                return Flux.just((T) List.of(spent.add(keys) ? 1L : 0L, 0L));
            }
        };
        var limiter = new RedisRateLimiter(storage, script, null);
        for (String route : List.of("seckill-buy-route", "order-route")) {
            limiter.getConfig().put(route, new RedisRateLimiter.Config().setReplenishRate(1).setBurstCapacity(1));
        }
        GatewayFilter first = gatewayFilter(limiter);
        GatewayFilter peer = gatewayFilter(limiter);
        assertEquals(HttpStatus.OK, response(first, "seckill-buy-route", "/api/seckill/1/buy"));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response(peer, "seckill-buy-route", "/api/seckill/2/buy"));
        assertEquals(HttpStatus.OK, response(peer, "order-route", "/api/orders/100"));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response(first, "order-route", "/api/orders/101"));
        assertEquals(Set.of(redisKeys("seckill-buy-route"), redisKeys("order-route")), spent);
    }

    private static List<String> redisKeys(String route) {
        String prefix = "request_rate_limiter.{v2:" + route + ":user:42}.";
        return List.of(prefix + "tokens", prefix + "timestamp");
    }

    private static GatewayFilter gatewayFilter(RedisRateLimiter limiter) {
        var factory = new RequestRateLimiterGatewayFilterFactory(limiter, new GatewayRateLimitConfig().userKeyResolver());
        return factory.apply(new RequestRateLimiterGatewayFilterFactory.Config());
    }

    private static HttpStatus response(GatewayFilter filter, String route, String path) {
        var exchange = exchange(route, path, "42", null);
        filter.filter(exchange, routed -> {
            routed.getResponse().setStatusCode(HttpStatus.OK);
            return Mono.empty();
        }).block();
        return HttpStatus.valueOf(exchange.getResponse().getStatusCode().value());
    }

    @Test
    void usersBehindOneNatHaveSeparateBudgetsAndAnonymousKeysUseTheSocketAddress() {
        var peer = new InetSocketAddress("127.0.0.1", 31000);
        String first = resolve("order-route", "/", "42", peer);
        String second = resolve("order-route", "/", "43", peer);
        var anonymous = exchange("order-route", "/", null, new InetSocketAddress("127.0.0.1", 31001))
                .mutate().request(request -> request.header("X-Forwarded-For", "192.0.2.3")).build();
        assertNotEquals(first, second);
        assertEquals("v2:order-route:ip:7f000001", resolver.resolve(anonymous).block());
        assertEquals(resolver.resolve(anonymous).block(), resolve("order-route", "/", null, peer));
        assertEquals("v2:order-route:ip:unknown", resolve("order-route", "/", null, null));
    }

    @Test
    void missingOrInvalidRouteFailsClosedBeforeIdentityResolution() {
        for (String route : new String[]{null, "untrusted{part}", "a".repeat(65)}) {
            var failure = assertThrows(ResponseStatusException.class, () -> resolve(route, "/api/seckill/1/buy", "42", null));
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, failure.getStatusCode());
        }
    }

    @Test
    void invalidAuthenticatedIdentitiesCannotBecomeIpKeys() {
        var failure = assertThrows(ResponseStatusException.class, () -> resolve("order-route", "/", "not-a-long", null));
        assertEquals(HttpStatus.UNAUTHORIZED, failure.getStatusCode());
    }

    private String resolve(String route, String path, String user, InetSocketAddress peer) {
        return resolver.resolve(exchange(route, path, user, peer)).block();
    }

    private static MockServerWebExchange exchange(String route, String path, String user, InetSocketAddress peer) {
        var request = MockServerHttpRequest.method(path.startsWith("/api/orders/") ? HttpMethod.GET : HttpMethod.POST, path);
        if (user != null) {
            request.header("X-User-Id", user);
        }
        if (peer != null) {
            request.remoteAddress(peer);
        }
        var exchange = MockServerWebExchange.from(request);
        if (route != null) {
            exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                    Route.async().id(route).uri("http://127.0.0.1").predicate(ignored -> true).build());
        }
        return exchange;
    }
}
