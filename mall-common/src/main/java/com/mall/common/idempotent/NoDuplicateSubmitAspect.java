package com.mall.common.idempotent;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.metrics.BusinessMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.Signature;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.validation.BindingResult;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Aspect
@Component
public class NoDuplicateSubmitAspect {

    private static final int MAX_METHOD_CACHE = 512;
    private static final ObjectMapper FALLBACK_MAPPER = new ObjectMapper().findAndRegisterModules();
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);
    private static final ThreadLocal<MessageDigest> SHA_256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    });

    private final ThreadPoolExecutor releases = new ThreadPoolExecutor(
            8, 8, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(64), runnable -> {
                var thread = new Thread(runnable, "duplicate-submit-release");
                thread.setDaemon(true);
                return thread;
            });
    private final ObjectProvider<StringRedisTemplate> redisTemplateProvider;
    private final ObjectProvider<BusinessMetrics> metricsProvider;
    private final ObjectProvider<ObjectMapper> objectMapperProvider;
    private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Method, String> methodSignatures = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Boolean> scopedLocalFlags = new ConcurrentHashMap<>();
    private volatile boolean localInFlight;
    private volatile boolean fastCrypto;
    private volatile Environment environment;
    private volatile boolean redisCached;
    private volatile StringRedisTemplate cachedRedisTemplate;
    private volatile boolean metricsCached;
    private volatile BusinessMetrics cachedMetrics;
    private volatile boolean mapperCached;
    private volatile ObjectMapper cachedObjectMapper;
    private Counter localAdmitted;
    private Counter scopedLocalAdmitted;
    private Counter redisAdmitted;

    @Autowired
    public NoDuplicateSubmitAspect(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            ObjectProvider<BusinessMetrics> metricsProvider,
            ObjectProvider<ObjectMapper> objectMapperProvider) {
        this.releases.allowCoreThreadTimeOut(true);
        this.redisTemplateProvider = redisTemplateProvider;
        this.metricsProvider = metricsProvider;
        this.objectMapperProvider = objectMapperProvider;
    }

    @Autowired
    void configureInFlight(@Value("${mall.submit.local-inflight:false}") boolean enabled, ObjectProvider<MeterRegistry> registries) {
        localInFlight = enabled;
        MeterRegistry registry = registries.getIfAvailable();
        if (registry != null) {
            localAdmitted = registry.counter("mall.submit.inflight.admitted", "scope", "local");
            scopedLocalAdmitted = registry.counter("mall.submit.scoped.admitted", "scope", "local");
            redisAdmitted = registry.counter("mall.submit.inflight.admitted", "scope", "redis");
            registry.gauge("mall.submit.fast_crypto.enabled", this, aspect -> aspect.fastCrypto ? 1.0 : 0.0);
        }
    }

    @Autowired(required = false)
    void configureEnvironment(ObjectProvider<Environment> environments) {
        environment = environments == null ? null : environments.getIfAvailable();
        scopedLocalFlags.clear();
    }

    @Autowired
    void configureFastCrypto(@Value("${mall.checkout.fast-crypto:false}") boolean enabled) {
        fastCrypto = enabled;
    }

    @Around("@annotation(noDuplicateSubmit)")
    public Object around(ProceedingJoinPoint joinPoint, NoDuplicateSubmit noDuplicateSubmit) throws Throwable {
        boolean eligible = noDuplicateSubmit.allowLocalInFlight() && noDuplicateSubmit.unlockOnFinish();
        String localProperty = noDuplicateSubmit.localProperty();
        boolean scoped = StringUtils.hasText(localProperty);
        boolean useLocal = eligible && (scoped ? isScopedLocalEnabled(localProperty) : localInFlight);
        if (useLocal) {
            String key = buildKey(joinPoint);
            if (!inFlight.add(key)) {
                throw duplicate(noDuplicateSubmit);
            }
            try {
                Counter counter = scoped ? scopedLocalAdmitted : localAdmitted;
                if (counter != null) {
                    counter.increment();
                }
                return joinPoint.proceed();
            } finally {
                inFlight.remove(key);
            }
        }
        StringRedisTemplate redisTemplate = resolveRedisTemplate();
        if (redisTemplate == null) {
            return joinPoint.proceed();
        }
        String key = buildKey(joinPoint);
        String token = UUID.randomUUID().toString();
        Duration ttl = Duration.ofSeconds(Math.max(1, noDuplicateSubmit.lockSeconds()));
        Boolean acquired;
        try {
            acquired = redisTemplate.opsForValue().setIfAbsent(key, token, ttl);
        } catch (Exception e) {
            log.warn("防重提交 Redis 不可用，降级放行 key={}", key, e);
            return joinPoint.proceed();
        }
        if (Boolean.FALSE.equals(acquired)) {
            throw duplicate(noDuplicateSubmit);
        }
        boolean release = noDuplicateSubmit.unlockOnFinish();
        try {
            if (eligible && !scoped && Boolean.TRUE.equals(acquired) && redisAdmitted != null) {
                redisAdmitted.increment();
            }
            return joinPoint.proceed();
        } catch (Throwable ex) {
            release = true;
            throw ex;
        } finally {
            if (release) {
                releaseQuietly(redisTemplate, key, token);
            }
        }
    }

    private boolean isScopedLocalEnabled(String propertyName) {
        Environment env = environment;
        if (env == null) {
            return false;
        }
        return scopedLocalFlags.computeIfAbsent(propertyName, name -> env.getProperty(name, Boolean.class, false));
    }

    private BizException duplicate(NoDuplicateSubmit rule) {
        BusinessMetrics metrics = resolveMetrics();
        if (metrics != null) {
            metrics.recordDuplicateSubmitRejected();
        }
        return new BizException(ResultCode.DUPLICATE_SUBMIT, rule.message());
    }

    private StringRedisTemplate resolveRedisTemplate() {
        if (fastCrypto) {
            if (!redisCached) {
                cachedRedisTemplate = redisTemplateProvider == null ? null : redisTemplateProvider.getIfAvailable();
                redisCached = true;
            }
            return cachedRedisTemplate;
        }
        return redisTemplateProvider == null ? null : redisTemplateProvider.getIfAvailable();
    }

    private BusinessMetrics resolveMetrics() {
        if (fastCrypto) {
            if (!metricsCached) {
                cachedMetrics = metricsProvider == null ? null : metricsProvider.getIfAvailable();
                metricsCached = true;
            }
            return cachedMetrics;
        }
        return metricsProvider == null ? null : metricsProvider.getIfAvailable();
    }

    private ObjectMapper resolveObjectMapper() {
        if (fastCrypto) {
            if (!mapperCached) {
                ObjectMapper bean = objectMapperProvider == null ? null : objectMapperProvider.getIfAvailable();
                cachedObjectMapper = bean == null ? FALLBACK_MAPPER : bean;
                mapperCached = true;
            }
            return cachedObjectMapper;
        }
        ObjectMapper bean = objectMapperProvider == null ? null : objectMapperProvider.getIfAvailable();
        return bean == null ? FALLBACK_MAPPER : bean;
    }

    private String buildKey(ProceedingJoinPoint joinPoint) {
        String actor = resolveActor();
        String method = resolveMethodSignature(joinPoint.getSignature());
        String digest = sha256(serializeArgs(joinPoint.getArgs()));
        return "idempotent:submit:" + actor + ":" + method + ":" + digest;
    }

    private String resolveMethodSignature(Signature signature) {
        if (fastCrypto && signature instanceof MethodSignature methodSignature) {
            Method method = methodSignature.getMethod();
            if (method != null) {
                String cached = methodSignatures.get(method);
                if (cached != null) {
                    return cached;
                }
                String value = signature.toLongString();
                if (methodSignatures.size() < MAX_METHOD_CACHE) {
                    methodSignatures.putIfAbsent(method, value);
                }
                return value;
            }
        }
        return signature.toLongString();
    }

    private String resolveActor() {
        Long userId = UserContext.get();
        if (userId != null) {
            return "u:" + userId;
        }
        if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attrs) {
            HttpServletRequest request = attrs.getRequest();
            String forwarded = request.getHeader("X-Forwarded-For");
            if (StringUtils.hasText(forwarded)) {
                String firstHop = forwarded.split(",")[0].trim();
                if (!firstHop.isEmpty()) {
                    return "ip:" + firstHop;
                }
            }
            if (StringUtils.hasText(request.getRemoteAddr())) {
                return "ip:" + request.getRemoteAddr().trim();
            }
        }
        return "anon";
    }

    private String serializeArgs(Object[] args) {
        if (args == null || args.length == 0) {
            return "";
        }
        List<Object> filtered = new ArrayList<>(args.length);
        for (Object arg : args) {
            if (arg instanceof ServletRequest || arg instanceof ServletResponse || arg instanceof BindingResult) {
                continue;
            }
            filtered.add(arg);
        }
        if (filtered.isEmpty()) {
            return "";
        }
        try {
            return resolveObjectMapper().writeValueAsString(filtered);
        } catch (JsonProcessingException e) {
            return Arrays.deepToString(filtered.toArray());
        }
    }

    private String sha256(String input) {
        if (fastCrypto) {
            MessageDigest digest = SHA_256.get();
            digest.reset();
            return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
        }
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    private void releaseQuietly(StringRedisTemplate redisTemplate, String key, String token) {
        try {
            var release = releases.submit(() -> {
                try {
                    redisTemplate.execute(RELEASE_SCRIPT, List.of(key), token);
                } catch (RuntimeException unavailable) {
                    recordUnlock(false);
                }
            });
            release.get(50, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            recordUnlock(true);
        } catch (TimeoutException timeout) {
            recordUnlock(true);
        } catch (ExecutionException | RejectedExecutionException unavailable) {
            recordUnlock(false);
        }
    }

    private void recordUnlock(boolean deferred) {
        try {
            var metrics = resolveMetrics();
            if (metrics != null) {
                if (deferred) {
                    metrics.recordUnlockDeferred();
                } else {
                    metrics.recordUnlockFailed();
                }
            }
        } catch (RuntimeException unavailable) {
            log.debug("Unlock telemetry unavailable", unavailable);
        }
    }

    @PreDestroy
    void close() {
        releases.shutdown();
    }
}
