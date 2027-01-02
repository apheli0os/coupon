package com.mall.gateway.filter;

import com.mall.gateway.filter.CheckoutRedisRateLimiter.Decision;
import com.mall.gateway.filter.CheckoutRedisRateLimiter.Outcome;
import io.micrometer.core.instrument.MeterRegistry;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.PathContainer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriUtils;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * 统一鉴权：
 * 1) 拦截外部直接访问内部 Feign 接口（/internal/）；
 * 2) 网关校验 JWT 后使用 headers.set 覆盖写入 X-User-Id / X-User-Role，防止客户端伪造请求头越权或绕过限流。
 */
@Component
public final class AuthGlobalFilter implements GlobalFilter, Ordered {

    private static final String USER_ID_HEADER = "X-User-Id";
    private static final String USER_ROLE_HEADER = "X-User-Role";
    private static final String INTERNAL_AUTH_HEADER = "X-Internal-Key";
    private static final String BLACKLIST_PREFIX = "auth:jwt:blacklist:";
    private static final String LOCAL_SIGNING_KEY = "mall-coupon-platform-default-secret-key-2026";
    private static final List<String> WHITE_LIST = List.of("/api/auth/token", "/api/auth/merchant-token", "/actuator/health");

    private final VerifiedIdentities identities;
    private final LongSupplier clock;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final GatewayAuthSigner signer;
    private final boolean fastCrypto;
    private CheckoutRedisRateLimiter checkoutLimiter;

    @Autowired(required = false)
    void combineQuota(CheckoutRedisRateLimiter limiter) {
        this.checkoutLimiter = limiter;
    }

    public AuthGlobalFilter(String secret) {
        this(secret, (ReactiveStringRedisTemplate) null);
    }

    public AuthGlobalFilter(String secret, ObjectProvider<ReactiveStringRedisTemplate> redisProvider, Environment environment) {
        this(secret, redisProvider, environment, "");
    }

    @Autowired
    public AuthGlobalFilter(
            @Value("${mall.jwt.secret:}") String secret,
            ObjectProvider<ReactiveStringRedisTemplate> redisProvider, Environment environment,
            @Value("${mall.internal.key:}") String internalKey) {
        this(configuredSecret(secret, environment.getActiveProfiles()), redisProvider.getIfAvailable(), internalKey,
                environment.getProperty("mall.gateway.identity-cache.enabled", Boolean.class, false),
                environment.getProperty("mall.checkout.fast-crypto", Boolean.class, false), System::currentTimeMillis);
    }

    private static String configuredSecret(String secret, String[] profiles) {
        if (StringUtils.hasText(secret) && !LOCAL_SIGNING_KEY.equals(secret.trim())
                && !"please-replace-with-k8s-secret-in-production".equals(secret.trim())) {
            return secret;
        }
        if (profiles.length > 0 && Arrays.stream(profiles).allMatch(p -> "dev".equals(p) || "local".equals(p))) {
            return LOCAL_SIGNING_KEY;
        }
        throw new IllegalStateException("Configure a private JWT_SECRET for this deployment");
    }

    AuthGlobalFilter(String secret, ReactiveStringRedisTemplate redisTemplate) {
        this(secret, redisTemplate, "");
    }

    AuthGlobalFilter(String secret, ReactiveStringRedisTemplate redisTemplate, String internalKey) {
        this(secret, redisTemplate, internalKey, false, false, System::currentTimeMillis);
    }

    AuthGlobalFilter(String secret, ReactiveStringRedisTemplate redisTemplate, String internalKey,
                     boolean reuseIdentity, LongSupplier clock) {
        this(secret, redisTemplate, internalKey, reuseIdentity, false, clock);
    }

    AuthGlobalFilter(String secret, ReactiveStringRedisTemplate redisTemplate, String internalKey,
                     boolean reuseIdentity, boolean fastCrypto, LongSupplier clock) {
        byte[] secretBytes = secret.getBytes(StandardCharsets.UTF_8);
        var parser = Jwts.parser().verifyWith(Keys.hmacShaKeyFor(secretBytes))
                .clock(() -> new Date(clock.getAsLong())).build();
        this.clock = clock;
        this.fastCrypto = fastCrypto;
        this.identities = new VerifiedIdentities(parser, reuseIdentity && redisTemplate != null, clock, secretBytes, fastCrypto);
        this.redisTemplate = redisTemplate;
        this.signer = GatewayAuthSigner.configured(internalKey);
    }

    @Autowired(required = false)
    void bindMeters(MeterRegistry registry) {
        identities.bind(registry);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (isInternalPath(exchange)) {
            return writeError(exchange, HttpStatus.FORBIDDEN, 403, "禁止访问内部接口");
        }
        String path = exchange.getRequest().getPath().value();
        if (WHITE_LIST.contains(path) || path.startsWith("/actuator/health/")) {
            ServerWebExchange cleaned = exchange.mutate()
                    .request(builder -> builder.headers(headers -> {
                        headers.remove(USER_ID_HEADER);
                        headers.remove(USER_ROLE_HEADER);
                        headers.remove(INTERNAL_AUTH_HEADER);
                        headers.remove(GatewayAuthSigner.HEADER);
                        TraceIdGlobalFilter.applyDeferredTraceHeaders(headers, exchange);
                    }))
                    .build();
            return chain.filter(cleaned);
        }

        String token = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        var identity = identities.resolve(token);
        PaymentGatewayTiming.verified(exchange);
        if (identity == null) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, 401, "未登录或登录已失效");
        }
        long userId = identity.userId();
        String role = identity.role();
        String jti = identity.jti();
        if (redisTemplate != null) {
            if (!StringUtils.hasText(jti)) {
                return writeError(exchange, HttpStatus.UNAUTHORIZED, 401, "未登录或登录已失效");
            }
            return authorize(exchange, userId, BLACKLIST_PREFIX + jti)
                    .flatMap(decision -> {
                        PaymentGatewayTiming.authorizationDecided(exchange);
                        if (decision.outcome() == Outcome.UNAVAILABLE) {
                            OrderResultObservation.authorizationUnavailable(exchange);
                            return writeError(exchange, HttpStatus.SERVICE_UNAVAILABLE, 503, "鉴权服务暂不可用，请稍后重试");
                        }
                        long now = clock.getAsLong();
                        if (decision.outcome() == Outcome.REVOKED || !identity.current(now)) {
                            return writeError(exchange, HttpStatus.UNAUTHORIZED, 401, "登录已失效，请重新登录");
                        }
                        if (decision.outcome() == Outcome.DENIED) {
                            var response = exchange.getResponse();
                            decision.quota().getHeaders().forEach(response.getHeaders()::set);
                            response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                            return response.setComplete();
                        }
                        return decision.forward(forward(exchange, chain, userId, role, attestation(identity, now)));
                    });
        }
        return forward(exchange, chain, userId, role, null);
    }

    private Mono<Decision> authorize(ServerWebExchange exchange, long userId, String key) {
        Mono<Decision> ordinary = Mono.defer(() -> redisTemplate.hasKey(key))
                .map(revoked -> Boolean.TRUE.equals(revoked) ? Decision.REVOKED : Decision.ACTIVE);
        Mono<Decision> read = checkoutLimiter == null ? ordinary
                : Mono.defer(() -> checkoutLimiter.inspect(exchange, userId, key)).switchIfEmpty(ordinary);
        return read.defaultIfEmpty(Decision.UNAVAILABLE).onErrorReturn(Decision.UNAVAILABLE);
    }

    private String attestation(VerifiedIdentities.Identity identity, long now) {
        if (signer == null || identity.expires() == Long.MAX_VALUE || identity.expires() / 1000L <= now / 1000L) {
            return null;
        }
        return signer.sign(identity.userId(), identity.role(), identity.merchant(), identity.jti(), identity.expires() / 1000L, now);
    }

    private Mono<Void> forward(ServerWebExchange exchange, GatewayFilterChain chain, long userId,
                               String role, String attestation) {
        PaymentGatewayTiming.authorized(exchange, attestation != null);
        ServerWebExchange mutated = exchange.mutate()
                .request(builder -> builder.headers(headers -> {
                    headers.set(USER_ID_HEADER, String.valueOf(userId));
                    headers.set(USER_ROLE_HEADER, role);
                    headers.remove(INTERNAL_AUTH_HEADER);
                    headers.remove(GatewayAuthSigner.HEADER);
                    if (attestation != null) {
                        headers.set(GatewayAuthSigner.HEADER, attestation);
                    }
                    TraceIdGlobalFilter.applyDeferredTraceHeaders(headers, exchange);
                }))
                .build();
        return chain.filter(mutated);
    }

    private boolean isInternalPath(ServerWebExchange exchange) {
        PathContainer path = exchange.getRequest().getPath().pathWithinApplication();
        if (fastCrypto) {
            for (PathContainer.Element element : path.elements()) {
                if (element instanceof PathContainer.PathSegment segment) {
                    String matched = segment.valueToMatch();
                    if (isInternalSegmentFast(matched)) {
                        return true;
                    }
                    String value = segment.value();
                    if (!value.equals(matched) && isInternalSegmentFast(value)) {
                        return true;
                    }
                }
            }
            return hasRawInternalSegment(path.value());
        }
        for (PathContainer.Element element : path.elements()) {
            if (element instanceof PathContainer.PathSegment segment) {
                if (isInternalSegment(segment.valueToMatch()) || isInternalSegment(segment.value())) {
                    return true;
                }
            }
        }
        for (String rawSegment : path.value().split("/")) {
            if (isInternalSegment(rawSegment)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasRawInternalSegment(String rawPath) {
        int len = rawPath.length();
        int start = 0;
        while (start < len) {
            int slash = rawPath.indexOf('/', start);
            int end = slash < 0 ? len : slash;
            if (end > start && isInternalSegmentFast(rawPath.substring(start, end))) {
                return true;
            }
            start = end + 1;
        }
        return false;
    }

    private boolean isInternalSegmentFast(String segment) {
        if (!StringUtils.hasText(segment)) {
            return false;
        }
        if ("internal".equalsIgnoreCase(stripMatrix(segment))) {
            return true;
        }
        if (segment.indexOf('%') < 0) {
            return false;
        }
        try {
            String decoded = UriUtils.decode(segment, StandardCharsets.UTF_8);
            return "internal".equalsIgnoreCase(stripMatrix(decoded));
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private boolean isInternalSegment(String segment) {
        if (!StringUtils.hasText(segment)) {
            return false;
        }
        if ("internal".equalsIgnoreCase(stripMatrix(segment))) {
            return true;
        }
        try {
            String decoded = UriUtils.decode(segment, StandardCharsets.UTF_8);
            return "internal".equalsIgnoreCase(stripMatrix(decoded));
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private String stripMatrix(String segment) {
        int semi = segment.indexOf(';');
        return semi >= 0 ? segment.substring(0, semi) : segment;
    }

    private Mono<Void> writeError(ServerWebExchange exchange, HttpStatus status, int code, String message) {
        var response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        String body = "{\"code\":" + code + ",\"message\":\"" + message + "\"}";
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.getBytes(StandardCharsets.UTF_8))));
    }

    @Override
    public int getOrder() {
        return -100;
    }
}
