package com.mall.gateway.filter;

import com.mall.gateway.config.GatewayRateLimitConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.cloud.gateway.filter.ratelimit.RateLimiter.Response;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ConfigurationService;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConfigurationProperties("spring.cloud.gateway.redis-rate-limiter")
@ConditionalOnProperty(name = "mall.gateway.combined-quota.enabled", havingValue = "true")
final class CheckoutRedisRateLimiter extends RedisRateLimiter {
    private static final Set<String> ROUTES = Set.of("coupon-claim-route", "coupon-route", "seckill-buy-route",
            "order-confirmed-pay-route", "order-route");
    private static final String PRECHECK = "if redis.call('exists',KEYS[3]) ~= 0 then return {-1,0} end\n";
    private final ReactiveStringRedisTemplate redis;
    private final RedisScript<List<Long>> guarded;
    private final boolean supported;
    private final Counter checked;
    private final Counter reused;

    CheckoutRedisRateLimiter(ReactiveStringRedisTemplate redis,
                             @Qualifier("redisRequestRateLimiterScript") RedisScript<List<Long>> script,
                             ConfigurationService configuration, MeterRegistry registry) {
        super(redis, script, configuration);
        this.redis = redis;
        supported = redis.getConnectionFactory() instanceof LettuceConnectionFactory client
                && client.getClusterConfiguration() == null;
        var combined = new DefaultRedisScript<List<Long>>();
        combined.setResultType(script.getResultType());
        combined.setScriptText(PRECHECK + script.getScriptAsString());
        guarded = combined;
        checked = registry.counter("mall.gateway.quota.combined.checked");
        reused = registry.counter("mall.gateway.quota.combined.reused");
        registry.gauge("mall.gateway.quota.combined.enabled", this, limiter -> limiter.supported ? 1 : 0);
    }

    enum Outcome { ACTIVE, REVOKED, UNAVAILABLE, DENIED }

    record Decision(Outcome outcome, String route, String account, Response quota) {
        static final Decision ACTIVE = new Decision(Outcome.ACTIVE, null, null, null);
        static final Decision REVOKED = new Decision(Outcome.REVOKED, null, null, null);
        static final Decision UNAVAILABLE = new Decision(Outcome.UNAVAILABLE, null, null, null);

        Mono<Void> forward(Mono<Void> chain) {
            if (quota == null) {
                return chain;
            }
            Permit permit = new Permit(this);
            return chain.contextWrite(context -> context.put(Permit.class, permit));
        }

        @Override
        public String toString() {
            return outcome.name();
        }
    }

    private static final class Permit {
        final Decision decision;
        final AtomicBoolean used = new AtomicBoolean();

        Permit(Decision decision) {
            this.decision = decision;
        }

        boolean claim(String route, String account) {
            return decision.outcome() == Outcome.ACTIVE && decision.route().equals(route)
                    && decision.account().equals(account) && used.compareAndSet(false, true);
        }
    }

    Mono<Decision> inspect(ServerWebExchange exchange, long buyer, String revocationKey) {
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (!supported || route == null || !ROUTES.contains(route.getId())) {
            return Mono.empty();
        }
        String name = route.getId();
        Config config = getConfig().get(name);
        if (config == null) {
            return Mono.empty();
        }
        String account = GatewayRateLimitConfig.userBudget(name, buyer);
        String prefix = "request_rate_limiter.{" + account + "}.";
        List<String> keys = List.of(prefix + "tokens", prefix + "timestamp", revocationKey);
        List<String> args = List.of(Integer.toString(config.getReplenishRate()), Integer.toString(config.getBurstCapacity()),
                "", Integer.toString(config.getRequestedTokens()));
        return redis.execute(guarded, keys, args).flatMapIterable(part -> part).take(3).collectList()
                .map(values -> decision(name, account, config, values));
    }

    private Decision decision(String route, String account, Config config, List<Long> values) {
        if (values.size() != 2) {
            return Decision.UNAVAILABLE;
        }
        long code = values.get(0);
        long remaining = values.get(1);
        if (code == -1) {
            return Decision.REVOKED;
        }
        long limit = config.getBurstCapacity() - (code == 1 ? (long) config.getRequestedTokens() : 0L);
        if (code < 0 || code > 1 || remaining < 0 || remaining > limit) {
            return Decision.UNAVAILABLE;
        }
        checked.increment();
        Response quota = new Response(code == 1, getHeaders(config, remaining));
        return new Decision(code == 1 ? Outcome.ACTIVE : Outcome.DENIED, route, account, quota);
    }

    @Override
    public Mono<Response> isAllowed(String routeId, String id) {
        return Mono.deferContextual(context -> {
            Permit permit = context.getOrDefault(Permit.class, null);
            if (permit == null) {
                return super.isAllowed(routeId, id);
            }
            if (!permit.claim(routeId, id)) {
                return Mono.just(new Response(false, Map.of()));
            }
            reused.increment();
            return Mono.just(permit.decision.quota());
        });
    }
}
