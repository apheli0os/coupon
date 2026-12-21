package com.mall.common.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.mall.common.cache.CacheReadMetrics.Outcome;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.function.Supplier;

/**
 * 多级缓存：Caffeine 本地缓存（10s） + Redis 分布式缓存。
 * - 读：本地 → Redis → 单飞互斥锁回源 DB → 逐层回填（防止热点 Key 失效瞬间缓存击穿）
 * - 删：删 Redis 后发布 Pub/Sub，所有实例清本地缓存，避免多实例脏读
 * - 空值用哨兵对象短 TTL 缓存，防缓存穿透
 * - 停机时通过 @PreDestroy 销毁监听容器，避免线程与连接泄漏
 */
@Slf4j
@Component
public final class MultiLevelCache {

    public static final String INVALIDATE_CHANNEL = "mall:cache:invalidate";
    private static final Duration LOCAL_TTL = Duration.ofSeconds(10);
    private static final Duration NULL_TTL = Duration.ofSeconds(30);
    private static final long MAX_LOCAL_SIZE = 5000;
    private static final int LOCK_STRIPES = 256;
    private static final NullValue NULL_MARKER = new NullValue();

    /** 非 final，保证 GenericJackson2JsonRedisSerializer 写入类型信息后可反序列化 */
    public static class NullValue implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    private final RedisTemplate<String, Object> redisTemplate;
    private final StringRedisTemplate stringRedisTemplate;
    private final RedisConnectionFactory connectionFactory;
    private final ConditionalCacheWrites writes;
    private final CacheReadMetrics metrics;
    private final Semaphore fallback;

    private final Cache<String, Object> localCache = Caffeine.newBuilder()
            .expireAfterWrite(LOCAL_TTL)
            .maximumSize(MAX_LOCAL_SIZE)
            .build();

    private final Object[] stripeLocks = initStripeLocks();
    private volatile RedisMessageListenerContainer listenerContainer;

    public MultiLevelCache(RedisTemplate<String, Object> redisTemplate, StringRedisTemplate stringRedisTemplate,
                           RedisConnectionFactory connectionFactory, ConditionalCacheWrites writes, CacheReadMetrics metrics,
                           @Value("${mall.cache.detail-fallback-concurrency:4}") int fallbackConcurrency) {
        if (fallbackConcurrency < 0) {
            throw new IllegalArgumentException("Detail fallback concurrency cannot be negative");
        }
        this.redisTemplate = redisTemplate;
        this.stringRedisTemplate = stringRedisTemplate;
        this.connectionFactory = connectionFactory;
        this.writes = writes;
        this.metrics = metrics;
        fallback = new Semaphore(fallbackConcurrency);
    }

    private static Object[] initStripeLocks() {
        Object[] locks = new Object[LOCK_STRIPES];
        for (int i = 0; i < LOCK_STRIPES; i++) {
            locks[i] = new Object();
        }
        return locks;
    }

    @PostConstruct
    public void initListener() {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener((message, pattern) -> {
            String key = new String(message.getBody(), StandardCharsets.UTF_8);
            synchronized (stripe(key)) {
                localCache.invalidate(key);
            }
            log.debug("本地缓存失效 key={}", key);
        }, new ChannelTopic(INVALIDATE_CHANNEL));
        container.afterPropertiesSet();
        container.start();
        this.listenerContainer = container;
    }

    @PreDestroy
    public void destroyListener() {
        RedisMessageListenerContainer container = this.listenerContainer;
        if (container != null) {
            try {
                container.destroy();
            } catch (Exception e) {
                log.warn("关闭缓存失效 Pub/Sub 监听容器异常", e);
            }
            this.listenerContainer = null;
        }
    }

    /** 两级缓存读取，带分段单飞互斥锁防缓存击穿 */
    public <T> T get(String key, Class<T> type, Supplier<T> loader, Duration ttl) {
        Object local = localCache.getIfPresent(key);
        if (local != null) {
            return hit(local, type, Outcome.LOCAL);
        }
        synchronized (stripe(key)) {
            local = localCache.getIfPresent(key);
            if (local != null) {
                return hit(local, type, Outcome.COALESCED);
            }
            String ticket;
            try {
                Object remote = redisTemplate.opsForValue().get(key);
                if (remote != null) {
                    T result = hit(remote, type, Outcome.REMOTE);
                    localCache.put(key, remote);
                    return result;
                }
                ticket = writes.begin(key);
            } catch (RuntimeException failure) {
                metrics.detail(Outcome.READ_ERROR);
                return loadWithoutCache(loader, failure);
            }
            T loaded = load(loader);
            Object toStore = loaded == null ? NULL_MARKER : loaded;
            try {
                if (writes.fill(key, ticket, toStore, loaded == null ? NULL_TTL : ttl)) {
                    localCache.put(key, toStore);
                } else {
                    metrics.detail(Outcome.STALE_FILL);
                }
            } catch (RuntimeException failure) {
                metrics.detail(Outcome.WRITE_ERROR);
                log.debug("Cache fill failed for key={}", key, failure);
            }
            return loaded;
        }
    }

    private <T> T loadWithoutCache(Supplier<T> loader, RuntimeException failure) {
        if (!fallback.tryAcquire()) {
            metrics.detail(Outcome.FALLBACK_BUSY);
            throw failure;
        }
        try {
            metrics.detail(Outcome.FALLBACK);
            return load(loader);
        } finally {
            fallback.release();
        }
    }

    private <T> T load(Supplier<T> loader) {
        metrics.detail(Outcome.DATABASE);
        try {
            T loaded = loader.get();
            if (loaded == null) {
                metrics.detail(Outcome.EMPTY);
            }
            return loaded;
        } catch (RuntimeException failure) {
            metrics.detail(Outcome.DATABASE_ERROR);
            throw failure;
        }
    }

    private Object stripe(String key) {
        return stripeLocks[Math.floorMod(key.hashCode(), LOCK_STRIPES)];
    }

    public void invalidate(String key) {
        synchronized (stripe(key)) {
            localCache.invalidate(key);
            try {
                writes.remove(key);
            } catch (RuntimeException failure) {
                metrics.detail(Outcome.EVICTION_ERROR);
                throw failure;
            }
        }
        try {
            stringRedisTemplate.convertAndSend(INVALIDATE_CHANNEL, key);
        } catch (Exception e) {
            metrics.detail(Outcome.EVICTION_ERROR);
            log.warn("缓存失效广播失败 key={}，本地已清理，其他实例最多脏读 10s", key, e);
        }
    }

    private <T> T hit(Object value, Class<T> type, Outcome source) {
        if (value instanceof NullValue) {
            metrics.detail(source);
            metrics.detail(Outcome.EMPTY);
            return null;
        }
        T result = type.cast(value);
        metrics.detail(source);
        return result;
    }
}
