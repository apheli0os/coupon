package com.mall.gateway.filter;

import com.mall.gateway.config.GatewayRateLimitConfig;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.web.ServerProperties;
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.cloud.gateway.config.GatewayAutoConfiguration;
import org.springframework.cloud.gateway.event.FilterArgsEvent;
import org.springframework.cloud.gateway.filter.factory.RequestRateLimiterGatewayFilterFactory;
import org.springframework.cloud.gateway.filter.ratelimit.RateLimiter;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.RedisClusterConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CheckoutRedisRateLimiterTest {
    private static final String ROUTE = "order-confirmed-pay-route";
    private static final String ACCOUNT = "v2:order-confirmed-pay-route:user:42";
    private final String key = UUID.randomUUID().toString();
    private final AtomicLong now = new AtomicLong(100_000L);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final MemoryRedis store = new MemoryRedis(new LettuceConnectionFactory());
    private final CheckoutRedisRateLimiter limiter = limiter(store);
    private final AuthGlobalFilter auth = filter(store, limiter);

    private static final class MemoryRedis extends ReactiveStringRedisTemplate {
        private final List<List<String>> calls = new ArrayList<>();
        private List<?> args;
        private Flux<List<Long>> reply = Flux.just(List.of(1L, 5L));
        private Mono<Boolean> revocationReply = Mono.just(false);
        private int lookups;
        private String text;

        MemoryRedis(LettuceConnectionFactory factory) {
            super(factory);
        }

        @Override
        public Mono<Boolean> hasKey(String id) {
            lookups++;
            return revocationReply;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> Flux<T> execute(RedisScript<T> script, List<String> keys, List<?> arguments) {
            calls.add(List.copyOf(keys));
            args = List.copyOf(arguments);
            text = script.getScriptAsString();
            return (Flux<T>) reply;
        }
    }

    private CheckoutRedisRateLimiter limiter(MemoryRedis storage) {
        var script = new DefaultRedisScript<List<Long>>();
        script.setScriptText("return {1,5}");
        var candidate = new CheckoutRedisRateLimiter(storage, script, null, registry);
        candidate.getConfig().put(ROUTE, new RedisRateLimiter.Config().setReplenishRate(3)
                .setBurstCapacity(7).setRequestedTokens(2));
        return candidate;
    }

    private AuthGlobalFilter filter(MemoryRedis storage, CheckoutRedisRateLimiter candidate) {
        var filter = new AuthGlobalFilter(key, storage, UUID.randomUUID().toString(), true, now::get);
        filter.combineQuota(candidate);
        return filter;
    }

    private String bearer() {
        return "Bearer " + Jwts.builder().id("checkout-eligibility").claim("userId", 42)
                .expiration(new Date(120_000L)).signWith(Keys.hmacShaKeyFor(key.getBytes(StandardCharsets.UTF_8))).compact();
    }

    private MockServerWebExchange exchange(String route) {
        var request = MockServerHttpRequest.post("/api/orders/51/pay-confirmed")
                .header(HttpHeaders.AUTHORIZATION, bearer()).header("X-User-Id", "314")
                .header("X-RateLimit-Remaining", "200");
        var exchange = MockServerWebExchange.from(request);
        exchange.getAttributes().put(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR,
                Route.async().id(route).uri("http://localhost").predicate(ignored -> true).build());
        return exchange;
    }

    @AfterEach
    void close() {
        registry.close();
    }

    @Test
    void singleCallUsesTheSameBudgetAndTheConfiguredPolicyWithoutTrustingBuyerHeaders() {
        var exchange = exchange(ROUTE);
        var quota = new RequestRateLimiterGatewayFilterFactory(limiter, new GatewayRateLimitConfig().userKeyResolver())
                .apply(new RequestRateLimiterGatewayFilterFactory.Config());
        auth.filter(exchange, front -> quota.filter(front, downstream -> {
            assertEquals("42", downstream.getRequest().getHeaders().getFirst("X-User-Id"));
            downstream.getResponse().setStatusCode(HttpStatus.OK);
            return downstream.getResponse().setComplete();
        })).block();
        assertEquals(HttpStatus.OK, exchange.getResponse().getStatusCode());
        assertEquals("5", exchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));
        assertEquals(0, store.lookups);
        String prefix = "request_rate_limiter.{" + ACCOUNT + "}.";
        assertEquals(List.of(List.of(prefix + "tokens", prefix + "timestamp", "auth:jwt:blacklist:checkout-eligibility")), store.calls);
        assertEquals(List.of("3", "7", "", "2"), store.args);
        assertTrue(store.text.startsWith("if redis.call('exists',KEYS[3])"));
        assertTrue(store.text.endsWith("return {1,5}"));
        assertEquals(1, registry.get("mall.gateway.quota.combined.checked").counter().count());
        assertEquals(1, registry.get("mall.gateway.quota.combined.reused").counter().count());
    }

    @Test
    void malformedUnavailableAndExpiredResultsCannotEnterTheRoute() {
        for (var invalid : List.of(List.<Long>of(), List.of(1L), List.of(1L, 0L, 2L), List.of(2L, 0L),
                List.of(0L, -2L), List.of(1L, 6L))) {
            store.reply = Flux.just(invalid);
            assertClosed(HttpStatus.SERVICE_UNAVAILABLE);
        }
        store.reply = Flux.error(new IllegalStateException("Redis unavailable"));
        assertClosed(HttpStatus.SERVICE_UNAVAILABLE);
        store.reply = Flux.empty();
        assertClosed(HttpStatus.SERVICE_UNAVAILABLE);
        store.reply = Flux.defer(() -> {
            now.set(120_000L);
            return Flux.just(List.of(1L, 1L));
        });
        assertClosed(HttpStatus.UNAUTHORIZED);
        assertEquals(0, store.lookups);
    }

    @Test
    void serverDistinguishesRevocationFromRateExhaustionEvenOnAParsedIdentityHit() {
        store.reply = Flux.just(List.of(0L, 1L));
        var response = assertClosed(HttpStatus.TOO_MANY_REQUESTS);
        assertEquals("1", response.getFirst("X-RateLimit-Remaining"));
        store.reply = Flux.just(List.of(-1L, 0L));
        assertNull(assertClosed(HttpStatus.UNAUTHORIZED).getFirst("X-RateLimit-Remaining"));
        assertEquals(2, store.calls.size());
        assertEquals(0, store.lookups);
    }

    private HttpHeaders assertClosed(HttpStatus status) {
        var exchange = exchange(ROUTE);
        auth.filter(exchange, ignored -> Mono.error(new AssertionError("unexpected dispatch"))).block();
        assertEquals(status, exchange.getResponse().getStatusCode());
        return exchange.getResponse().getHeaders();
    }

    @Test
    void redisClusterAndUnconfiguredRoutesUseTheExistingTwoOperations() {
        var clustered = new MemoryRedis(new LettuceConnectionFactory(new RedisClusterConfiguration()));
        var clusterLimiter = limiter(clustered);
        var quota = new RequestRateLimiterGatewayFilterFactory(clusterLimiter, new GatewayRateLimitConfig().userKeyResolver())
                .apply(new RequestRateLimiterGatewayFilterFactory.Config());
        filter(clustered, clusterLimiter).filter(exchange(ROUTE),
                allowed -> quota.filter(allowed, ignored -> Mono.empty())).block();
        assertEquals(1, clustered.lookups);
        assertEquals(1, clustered.calls.size());
        assertEquals(2, clustered.calls.get(0).size());
        assertEquals("return {1,5}", clustered.text);
        auth.filter(exchange("seckill-read-route"), ignored -> Mono.empty()).block();
        auth.filter(exchange("coupon-route"), ignored -> Mono.empty()).block();
        assertEquals(2, store.lookups);
        assertTrue(store.calls.isEmpty());
    }

    @Test
    void aGrantCannotPayForAnotherUserOrRouteOrBeRedeemedTwice() {
        var exchange = exchange(ROUTE);
        var grant = limiter.inspect(exchange, 42L, "revoked").block();
        var checks = Flux.concat(limiter.isAllowed(ROUTE, "foreign"),
                limiter.isAllowed("another-route", ACCOUNT),
                limiter.isAllowed(ROUTE, ACCOUNT), limiter.isAllowed(ROUTE, ACCOUNT))
                .map(item -> item.isAllowed()).collectList();
        var results = new ArrayList<Boolean>();
        Mono<Void> first = grant.forward(checks.doOnNext(results::addAll).then());
        first.block();
        first.block();
        assertEquals(List.of(false, false, true, false, false, false, false, false), results);
        assertEquals(1, store.calls.size());
        assertFalse(grant.toString().contains("42"));
    }

    @Test
    void springAutoConfigurationWiresCombinedLimiterOnlyWhenEnabled() throws Exception {
        Class<?> gatewayRedisAuto = Class.forName("org.springframework.cloud.gateway.config.GatewayRedisAutoConfiguration");
        var runner = new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        WebFluxAutoConfiguration.class, GatewayAutoConfiguration.class, gatewayRedisAuto))
                .withBean(ServerProperties.class, ServerProperties::new)
                .withBean(ReactiveRedisConnectionFactory.class, store::getConnectionFactory)
                .withBean(ReactiveStringRedisTemplate.class, () -> store)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withUserConfiguration(CheckoutRedisRateLimiter.class, AuthGlobalFilter.class, GatewayRateLimitConfig.class)
                .withPropertyValues("mall.jwt.secret=" + key);

        runner.run(context -> {
            assertNull(context.getStartupFailure());
            assertTrue(context.getBeansOfType(CheckoutRedisRateLimiter.class).isEmpty());
            assertInstanceOf(RedisRateLimiter.class, context.getBean(RateLimiter.class));
        });

        runner.withPropertyValues("mall.gateway.combined-quota.enabled=true")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    CheckoutRedisRateLimiter bean = context.getBean(CheckoutRedisRateLimiter.class);
                    assertSame(bean, context.getBean(RateLimiter.class));
                    assertSame(bean, context.getBean(RedisRateLimiter.class));
                    context.publishEvent(new FilterArgsEvent(this, ROUTE, Map.of(
                            "redis-rate-limiter.replenishRate", "100",
                            "redis-rate-limiter.burstCapacity", "200")));
                    assertEquals(100, bean.getConfig().get(ROUTE).getReplenishRate());
                    assertEquals(200, bean.getConfig().get(ROUTE).getBurstCapacity());
                    assertEquals(0.0, context.getBean(MeterRegistry.class)
                            .get("mall.gateway.quota.local_bucket.enabled").gauge().value());
                });

        runner.withPropertyValues(
                        "mall.gateway.combined-quota.enabled=true",
                        "mall.gateway.combined-quota.local-bucket=true")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    CheckoutRedisRateLimiter bean = context.getBean(CheckoutRedisRateLimiter.class);
                    assertSame(bean, context.getBean(RateLimiter.class));
                    assertEquals(1.0, context.getBean(MeterRegistry.class)
                            .get("mall.gateway.quota.local_bucket.enabled").gauge().value());
                });
    }

    @Test
    void localBucketUsesReadOnlyRevocationCheckAndEnforcesBurstAndRefill() {
        var localRegistry = new SimpleMeterRegistry();
        var localStore = new MemoryRedis(new LettuceConnectionFactory());
        var script = new DefaultRedisScript<List<Long>>();
        script.setScriptText("return {1,5}");
        var localLimiter = new CheckoutRedisRateLimiter(localStore, script, null, localRegistry, true, now::get);
        localLimiter.getConfig().put(ROUTE, new RedisRateLimiter.Config().setReplenishRate(3)
                .setBurstCapacity(7).setRequestedTokens(2));
        var localAuth = filter(localStore, localLimiter);
        var quota = new RequestRateLimiterGatewayFilterFactory(localLimiter, new GatewayRateLimitConfig().userKeyResolver())
                .apply(new RequestRateLimiterGatewayFilterFactory.Config());

        for (String expectedRemaining : List.of("5", "3", "1")) {
            var exchange = exchange(ROUTE);
            localAuth.filter(exchange, front -> quota.filter(front, downstream -> {
                downstream.getResponse().setStatusCode(HttpStatus.OK);
                return downstream.getResponse().setComplete();
            })).block();
            assertEquals(HttpStatus.OK, exchange.getResponse().getStatusCode());
            assertEquals(expectedRemaining, exchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));
        }

        var deniedExchange = exchange(ROUTE);
        localAuth.filter(deniedExchange, ignored -> Mono.error(new AssertionError("unexpected dispatch"))).block();
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, deniedExchange.getResponse().getStatusCode());
        assertEquals("1", deniedExchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));

        now.addAndGet(1_000L);
        var refilledExchange = exchange(ROUTE);
        localAuth.filter(refilledExchange, front -> quota.filter(front, downstream -> {
            downstream.getResponse().setStatusCode(HttpStatus.OK);
            return downstream.getResponse().setComplete();
        })).block();
        assertEquals(HttpStatus.OK, refilledExchange.getResponse().getStatusCode());
        assertEquals("2", refilledExchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));

        assertTrue(localStore.calls.isEmpty());
        assertEquals(5, localStore.lookups);
        assertEquals(1.0, localRegistry.get("mall.gateway.quota.local_bucket.enabled").gauge().value());
        assertEquals(5.0, localRegistry.get("mall.gateway.quota.combined.checked").counter().count());
        assertEquals(4.0, localRegistry.get("mall.gateway.quota.combined.reused").counter().count());
        assertEquals(5.0, localRegistry.get("mall.gateway.quota.local_bucket.checked").counter().count());
        assertEquals(1.0, localRegistry.get("mall.gateway.quota.local_bucket.denied").counter().count());
        localRegistry.close();
    }

    @Test
    void localBucketFailsClosedOnRevokedEmptyAndRedisErrorWithoutDebitingTokens() {
        var localRegistry = new SimpleMeterRegistry();
        var localStore = new MemoryRedis(new LettuceConnectionFactory());
        var script = new DefaultRedisScript<List<Long>>();
        script.setScriptText("return {1,5}");
        var localLimiter = new CheckoutRedisRateLimiter(localStore, script, null, localRegistry, true, now::get);
        localLimiter.getConfig().put(ROUTE, new RedisRateLimiter.Config().setReplenishRate(3)
                .setBurstCapacity(7).setRequestedTokens(2));
        var localAuth = filter(localStore, localLimiter);

        localStore.revocationReply = Mono.just(true);
        var revoked = exchange(ROUTE);
        localAuth.filter(revoked, ignored -> Mono.error(new AssertionError("unexpected dispatch"))).block();
        assertEquals(HttpStatus.UNAUTHORIZED, revoked.getResponse().getStatusCode());
        assertNull(revoked.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));

        localStore.revocationReply = Mono.empty();
        var empty = exchange(ROUTE);
        localAuth.filter(empty, ignored -> Mono.error(new AssertionError("unexpected dispatch"))).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, empty.getResponse().getStatusCode());
        assertEquals(2, localStore.lookups);

        localStore.revocationReply = Mono.error(new IllegalStateException("Redis unavailable"));
        var errored = exchange(ROUTE);
        localAuth.filter(errored, ignored -> Mono.error(new AssertionError("unexpected dispatch"))).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, errored.getResponse().getStatusCode());

        localStore.revocationReply = Mono.just(false);
        var allowed = exchange(ROUTE);
        var quota = new RequestRateLimiterGatewayFilterFactory(localLimiter, new GatewayRateLimitConfig().userKeyResolver())
                .apply(new RequestRateLimiterGatewayFilterFactory.Config());
        localAuth.filter(allowed, front -> quota.filter(front, downstream -> {
            downstream.getResponse().setStatusCode(HttpStatus.OK);
            return downstream.getResponse().setComplete();
        })).block();
        assertEquals(HttpStatus.OK, allowed.getResponse().getStatusCode());
        assertEquals("5", allowed.getResponse().getHeaders().getFirst("X-RateLimit-Remaining"));
        assertTrue(localStore.calls.isEmpty());
        assertEquals(4, localStore.lookups);
        assertEquals(1.0, localRegistry.get("mall.gateway.quota.local_bucket.checked").counter().count());
        localRegistry.close();
    }
}
