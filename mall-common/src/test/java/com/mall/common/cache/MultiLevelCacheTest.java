package com.mall.common.cache;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MultiLevelCacheTest {

    @Test
    @SuppressWarnings("unchecked")
    void get_shouldPreventCacheBreakdownWithSingleflightLock() throws Exception {
        RedisTemplate<String, Object> redisTemplate = mock(RedisTemplate.class);
        ValueOperations<String, Object> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("hot:key")).thenReturn(null);

        var writes = mock(ConditionalCacheWrites.class);
        when(writes.begin(any())).thenReturn("owner");
        when(writes.fill(any(), any(), any(), any())).thenReturn(true);
        MultiLevelCache cache = new MultiLevelCache(
                redisTemplate, mock(StringRedisTemplate.class), mock(RedisConnectionFactory.class), writes,
                new CacheReadMetrics(new SimpleMeterRegistry()), 4);

        AtomicInteger dbLoads = new AtomicInteger(0);
        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        String value = cache.get("hot:key", String.class, () -> {
                            dbLoads.incrementAndGet();
                            try {
                                Thread.sleep(40);
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                            return "loaded-value";
                        }, Duration.ofMinutes(5));
                        assertEquals("loaded-value", value);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            ready.await();
            start.countDown();
            done.await();
        } finally {
            pool.shutdownNow();
        }

        assertEquals(1, dbLoads.get(), "高并发同 Key 缓存击穿时只应回源 DB 一次");
        verify(valueOps).get("hot:key");
        verify(writes, times(1)).fill(eq("hot:key"), eq("owner"), eq("loaded-value"), any(Duration.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void get_shouldCacheNullMarkerToPreventPenetration() {
        RedisTemplate<String, Object> redisTemplate = mock(RedisTemplate.class);
        ValueOperations<String, Object> valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("missing:key")).thenReturn(null);

        var writes = mock(ConditionalCacheWrites.class);
        when(writes.begin(any())).thenReturn("owner");
        when(writes.fill(any(), any(), any(), any())).thenReturn(true);
        MultiLevelCache cache = new MultiLevelCache(
                redisTemplate, mock(StringRedisTemplate.class), mock(RedisConnectionFactory.class), writes,
                new CacheReadMetrics(new SimpleMeterRegistry()), 4);
        AtomicInteger loads = new AtomicInteger(0);

        assertNull(cache.get("missing:key", String.class, () -> {
            loads.incrementAndGet();
            return null;
        }, Duration.ofMinutes(5)));
        assertNull(cache.get("missing:key", String.class, () -> {
            loads.incrementAndGet();
            return null;
        }, Duration.ofMinutes(5)));

        assertEquals(1, loads.get(), "空值哨兵应被缓存，第二次命中本地缓存不再回源 DB");
    }

    @Test
    @SuppressWarnings("unchecked")
    void staleFillCannotPopulateTheLocalCacheOrOverwriteAnotherGeneration() {
        RedisTemplate<String, Object> redis = mock(RedisTemplate.class);
        ValueOperations<String, Object> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.get("coupon:{91}:template")).thenReturn(null, "v2");
        var writes = mock(ConditionalCacheWrites.class);
        when(writes.begin(any())).thenReturn("before");
        var metrics = new SimpleMeterRegistry();
        var cache = new MultiLevelCache(redis, mock(), mock(), writes, new CacheReadMetrics(metrics), 4);
        String key = "coupon:{91}:template";
        assertEquals("v1", cache.get(key, String.class, () -> "v1", Duration.ofMinutes(5)));
        assertEquals("v2", cache.get(key, String.class, () -> "unexpected", Duration.ofMinutes(5)));
        assertEquals("v2", cache.get(key, String.class, () -> "unexpected", Duration.ofMinutes(5)));
        assertEquals(1, metrics.get("mall.cache.events").tags("cache", "detail", "outcome", "stale_fill").counter().count());
        assertEquals(1, metrics.get("mall.cache.events").tags("cache", "detail", "outcome", "local").counter().count());
        cache.invalidate(key);
        verify(writes).remove(key);
        assertEquals(key + ":cache-fill", ConditionalCacheWrites.ticketKey(key));
        assertEquals("{untagged}:cache-fill", ConditionalCacheWrites.ticketKey("untagged"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void failuresDuringLookupAndFillDoNotCacheUnverifiedDataOrRetrySql() {
        RedisTemplate<String, Object> redis = mock(RedisTemplate.class);
        ValueOperations<String, Object> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.get("k")).thenThrow(new IllegalStateException()).thenReturn(null).thenReturn(37L).thenReturn("current");
        var writes = mock(ConditionalCacheWrites.class);
        when(writes.begin("k")).thenReturn("ticket");
        when(writes.fill(any(), any(), any(), any())).thenThrow(new IllegalStateException());
        var meter = new SimpleMeterRegistry();
        var cache = new MultiLevelCache(redis, mock(), mock(), writes, new CacheReadMetrics(meter), 1);
        var ttl = Duration.ofSeconds(10);
        assertEquals("read failed", cache.get("k", String.class, () -> "read failed", ttl));
        assertEquals("fill failed", cache.get("k", String.class, () -> "fill failed", ttl));
        assertEquals("bad type", cache.get("k", String.class, () -> "bad type", ttl));
        assertEquals("current", cache.get("k", String.class, () -> "unexpected", ttl));
        assertEquals("current", cache.get("k", String.class, () -> "unexpected", ttl));
        assertEquals(3, count(meter, "database"));
        assertEquals(2, count(meter, "fallback"));
        assertEquals(1, count(meter, "write_error"));
        assertEquals(1, count(meter, "local"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void exhaustedFallbackNeverEntersTheLoaderAndDatabaseFailureReleasesThePermit() {
        RedisTemplate<String, Object> redis = mock(RedisTemplate.class);
        var offline = new IllegalStateException("redis");
        var database = new IllegalStateException("sql");
        when(redis.opsForValue()).thenThrow(offline);
        var meter = new SimpleMeterRegistry();
        var cache = new MultiLevelCache(redis, mock(), mock(), mock(), new CacheReadMetrics(meter), 1);
        var ttl = Duration.ofSeconds(10);
        assertSame(database, assertThrows(IllegalStateException.class, () -> cache.get("first", String.class, () -> {
            assertSame(offline, assertThrows(IllegalStateException.class,
                    () -> cache.get("second", String.class, () -> "unexpected", ttl)));
            throw database;
        }, ttl)));
        assertEquals("ok", cache.get("first", String.class, () -> "ok", ttl));
        assertEquals(1, count(meter, "fallback_busy"));
        assertEquals(1, count(meter, "database_error"));
        assertEquals(2, count(meter, "database"));
    }

    private double count(SimpleMeterRegistry meter, String outcome) {
        return meter.get("mall.cache.events").tags("cache", "detail", "outcome", outcome).counter().count();
    }
}
