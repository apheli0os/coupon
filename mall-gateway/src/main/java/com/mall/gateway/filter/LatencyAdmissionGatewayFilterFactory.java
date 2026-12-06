package com.mall.gateway.filter;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

@Component
public class LatencyAdmissionGatewayFilterFactory
        extends AbstractGatewayFilterFactory<LatencyAdmissionGatewayFilterFactory.Config> {

    private static final String BUSINESS_CODE_HEADER = "X-Mall-Business-Code";
    private static final Pattern ACTIVITY_BUY_PATH = Pattern.compile("^/api/seckill/([0-9]{1,19})/buy/?$");

    private final MeterRegistry metrics;
    private final ObjectProvider<KafkaBacklogGuard> backlogGuard;
    private final ConcurrentMap<String, RouteLimiters> routes = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, AtomicInteger> enforcement = new ConcurrentHashMap<>();

    public LatencyAdmissionGatewayFilterFactory(MeterRegistry metrics, ObjectProvider<KafkaBacklogGuard> backlogGuard) {
        super(Config.class);
        this.metrics = metrics;
        this.backlogGuard = backlogGuard;
    }

    @Override
    public GatewayFilter apply(Config config) {
        AdaptiveConcurrencyLimiter.Policy policy = new AdaptiveConcurrencyLimiter.Policy(
                config.minimum, config.initial, config.maximum, config.window, config.minSamples, config.target);
        RouteLimiters route = routes.computeIfAbsent(config.metricTag, tag -> RouteLimiters.create(policy, config.perActivity));
        AdaptiveConcurrencyLimiter limiter = route.admission();
        ActivityLimiters activities = route.activities();
        Gauge.builder("mall.gateway.adaptive.limit", limiter, AdaptiveConcurrencyLimiter::limit)
                .tag("route", config.metricTag).register(metrics);
        Gauge.builder("mall.gateway.adaptive.inflight", limiter, AdaptiveConcurrencyLimiter::inFlight)
                .tag("route", config.metricTag).register(metrics);
        if (activities != null) {
            Gauge.builder("mall.gateway.adaptive.activities", activities, ActivityLimiters::tracked)
                    .tag("route", config.metricTag).register(metrics);
        }
        enforcement.computeIfAbsent(config.metricTag, tag -> {
            AtomicInteger value = new AtomicInteger();
            Gauge.builder("mall.gateway.adaptive.enforcing", value, AtomicInteger::get)
                    .tag("route", tag).register(metrics);
            return value;
        }).set(config.enabled ? 1 : 0);
        Counter concurrencyRejected = rejectionCounter(config, "concurrency");
        Counter backlogRejected = rejectionCounter(config, "backlog");
        KafkaBacklogGuard guard = config.checkBacklog ? backlogGuard.getIfAvailable() : null;

        return (exchange, chain) -> Mono.defer(() -> {
            if (!config.enabled || !matches(config, exchange)) {
                return chain.filter(exchange);
            }
            if (guard != null && !guard.admitting()) {
                backlogRejected.increment();
                return reject(exchange, HttpStatus.SERVICE_UNAVAILABLE, "订单处理暂时繁忙");
            }
            Long activityId = activities == null ? null : activityId(exchange);
            if (activities != null && activityId == null) {
                return reject(exchange, HttpStatus.BAD_REQUEST, "无效的活动编号");
            }
            if (!limiter.tryAcquire()) {
                concurrencyRejected.increment();
                return reject(exchange, HttpStatus.TOO_MANY_REQUESTS, "当前请求过多，请稍后再试");
            }
            if (activities != null && !activities.tryAcquire(activityId)) {
                limiter.complete(0, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
                concurrencyRejected.increment();
                return reject(exchange, HttpStatus.TOO_MANY_REQUESTS, "当前请求过多，请稍后再试");
            }
            long start = System.nanoTime();
            return Mono.defer(() -> chain.filter(exchange)).doFinally(signal -> {
                long elapsed = System.nanoTime() - start;
                var outcome = outcome(exchange, signal);
                if (activities == null) {
                    limiter.complete(elapsed, outcome);
                } else {
                    activities.complete(activityId, elapsed, outcome);
                    limiter.complete(elapsed, AdaptiveConcurrencyLimiter.Outcome.NEUTRAL);
                }
            });
        });
    }

    private static Long activityId(ServerWebExchange exchange) {
        var match = ACTIVITY_BUY_PATH.matcher(exchange.getRequest().getURI().getPath());
        if (!match.matches()) {
            return null;
        }
        try {
            return Long.valueOf(match.group(1));
        } catch (NumberFormatException outOfRange) {
            return null;
        }
    }

    private static boolean matches(Config config, ServerWebExchange exchange) {
        if (config.onlyGetPath == null) {
            return true;
        }
        return exchange.getRequest().getMethod() == HttpMethod.GET
                && config.onlyGetPath.equals(exchange.getRequest().getPath().pathWithinApplication().value());
    }

    private Counter rejectionCounter(Config config, String reason) {
        return Counter.builder("mall.gateway.adaptive.rejected")
                .tag("route", config.metricTag).tag("reason", reason).register(metrics);
    }

    static AdaptiveConcurrencyLimiter.Outcome outcome(ServerWebExchange exchange, SignalType signal) {
        if (signal == SignalType.CANCEL) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        HttpStatusCode status = exchange.getResponse().getStatusCode();
        boolean httpFailure = status != null && status.is5xxServerError();
        if (signal == SignalType.ON_ERROR || httpFailure) {
            return AdaptiveConcurrencyLimiter.Outcome.FAILURE;
        }
        if (status != null && status.is4xxClientError()) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        String businessCode = exchange.getResponse().getHeaders().getFirst(BUSINESS_CODE_HEADER);
        if ("500".equals(businessCode) || "9002".equals(businessCode)) {
            return AdaptiveConcurrencyLimiter.Outcome.FAILURE;
        }
        if (status != null && !status.is2xxSuccessful()) {
            return AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
        }
        return businessCode == null || "0".equals(businessCode)
                ? AdaptiveConcurrencyLimiter.Outcome.SUCCESS : AdaptiveConcurrencyLimiter.Outcome.NEUTRAL;
    }

    private static Mono<Void> reject(ServerWebExchange exchange, HttpStatus status, String message) {
        var response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        if (status != HttpStatus.BAD_REQUEST) {
            response.getHeaders().set(HttpHeaders.RETRY_AFTER, "1");
        }
        byte[] body = ("{\"code\":" + status.value() + ",\"message\":\"" + message + "\"}")
                .getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body)));
    }

    private record RouteLimiters(AdaptiveConcurrencyLimiter admission, ActivityLimiters activities) {
        static RouteLimiters create(AdaptiveConcurrencyLimiter.Policy policy, boolean perActivity) {
            if (!perActivity) {
                return new RouteLimiters(new AdaptiveConcurrencyLimiter(policy, System::nanoTime), null);
            }
            int ceiling = policy.maximum();
            var routePolicy = new AdaptiveConcurrencyLimiter.Policy(ceiling, ceiling, ceiling,
                    policy.window(), policy.minSamples(), policy.target());
            return new RouteLimiters(new AdaptiveConcurrencyLimiter(routePolicy, System::nanoTime), new ActivityLimiters(policy));
        }
    }

    private static final class ActivityLimiters {
        private final AdaptiveConcurrencyLimiter.Policy policy;
        private final Map<Long, AdaptiveConcurrencyLimiter> active = new HashMap<>();
        private final Cache<Long, AdaptiveConcurrencyLimiter> idle = Caffeine.newBuilder()
                .maximumSize(1024)
                .expireAfterAccess(Duration.ofMinutes(10))
                .build();

        private ActivityLimiters(AdaptiveConcurrencyLimiter.Policy route) {
            if (route.maximum() < 2) {
                throw new IllegalArgumentException("Per-activity limiting requires a route maximum of at least two");
            }
            this.policy = new AdaptiveConcurrencyLimiter.Policy(activityShare(route.minimum()),
                    activityShare(route.initial()), activityShare(route.maximum()),
                    route.window(), route.minSamples(), route.target());
        }

        private static int activityShare(int limit) {
            return Math.max(1, limit / 4);
        }

        synchronized boolean tryAcquire(long id) {
            var limiter = active.get(id);
            if (limiter != null) {
                return limiter.tryAcquire();
            }
            limiter = idle.asMap().remove(id);
            if (limiter == null) {
                limiter = new AdaptiveConcurrencyLimiter(policy, System::nanoTime);
            }
            if (limiter.tryAcquire()) {
                active.put(id, limiter);
                return true;
            }
            return false;
        }

        synchronized void complete(long id, long elapsed, AdaptiveConcurrencyLimiter.Outcome outcome) {
            var limiter = active.get(id);
            limiter.complete(elapsed, outcome);
            if (limiter.inFlight() == 0) {
                idle.put(id, limiter);
                active.remove(id);
            }
        }

        synchronized long tracked() {
            idle.cleanUp();
            return active.size() + idle.estimatedSize();
        }
    }

    @Getter
    @Setter
    public static class Config {
        private boolean enabled = true;
        private boolean checkBacklog;
        private boolean perActivity;
        private String onlyGetPath;
        private String metricTag = "default";
        private int minimum = 4;
        private int initial = 64;
        private int maximum = 256;
        private int minSamples = 100;
        private Duration window = Duration.ofSeconds(10);
        private Duration target = Duration.ofMillis(100);
    }
}
