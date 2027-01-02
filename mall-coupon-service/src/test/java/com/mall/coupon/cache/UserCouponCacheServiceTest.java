package com.mall.coupon.cache;

import com.mall.common.constants.RedisKey;
import com.mall.common.cache.CacheReadMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.UserCouponMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.mock.env.MockEnvironment;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class UserCouponCacheServiceTest {

    @Test
    @SuppressWarnings("unchecked")
    void emptyHintsRecheckRedisAndNeverHideConcurrentGrants() {
        var redis = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> sets = mock();
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var now = LocalDateTime.now();
        var coupon = new UserCoupon();
        coupon.setId(123L);
        when(redis.opsForZSet()).thenReturn(sets);
        when(sets.range(RedisKey.userUnusedCouponZSet(7L), 0, 1))
                .thenReturn(Set.of("-1")).thenReturn(Set.of("-1", "123"));
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("-1")).thenReturn(List.of("123"));
        when(mapper.selectList(any())).thenReturn(List.of(coupon));
        assertTrue(cache.listUnusedCoupons(7L, now).isEmpty());
        assertTrue(cache.listUnusedCoupons(7L, now).isEmpty());
        verify(mapper, never()).selectList(any());
        assertEquals(List.of(coupon), cache.listUnusedCoupons(7L, now));
        verify(sets, times(2)).range(RedisKey.userUnusedCouponZSet(7L), 0, 1);
        verify(mapper, times(1)).selectList(any());
        assertEquals(2, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "empty").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void missingSentinelAndFailedProbeBothRequireFreshWalletReads() {
        var redis = mock(StringRedisTemplate.class);
        ZSetOperations<String, String> sets = mock();
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var now = LocalDateTime.now();
        var coupon = new UserCoupon();
        coupon.setId(456L);
        when(redis.opsForZSet()).thenReturn(sets);
        when(sets.range(any(), eq(0L), eq(1L))).thenReturn(Set.of()).thenThrow(new IllegalStateException("unavailable"));
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("-1")).thenReturn(List.of("__MISS__", "2345678901234567890")).thenReturn(List.of("-1"));
        when(mapper.selectList(any())).thenReturn(List.of(coupon));
        assertTrue(cache.listUnusedCoupons(7L, now).isEmpty());
        assertEquals(List.of(coupon), cache.listUnusedCoupons(7L, now));
        assertTrue(cache.listUnusedCoupons(8L, now).isEmpty());
        assertEquals(List.of(coupon), cache.listUnusedCoupons(8L, now));
        verify(mapper, times(2)).selectList(any());
        verify(redis, times(3)).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any());
        verify(redis).execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), eq("2345678901234567890"),
                eq("1800"), eq("456"), any());
        assertEquals(1, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "read_error").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void listUnusedCoupons_shouldUseAtomicReadMissPopulateAndHitPaths() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        UserCouponMapper mapper = mock(UserCouponMapper.class);
        UserCouponCacheService cacheService = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(new SimpleMeterRegistry()));

        LocalDateTime now = LocalDateTime.now();
        String key = RedisKey.userUnusedCouponZSet(1001L);
        String epochKey = RedisKey.userUnusedCouponEpoch(1001L);

        assertTrue(cacheService.listUnusedCoupons(null, now).isEmpty());

        UserCoupon coupon = new UserCoupon();
        coupon.setId(501L);
        coupon.setUserId(1001L);
        coupon.setExpireTime(now.plusDays(3));

        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(key, epochKey)), any(), any(), any(), any(), any()))
                .thenReturn(List.of("__MISS__", "2345678901234567890"));
        when(mapper.selectList(any())).thenReturn(List.of(coupon));
        List<UserCoupon> loaded = cacheService.listUnusedCoupons(1001L, now);
        assertEquals(1, loaded.size());
        verify(redis).execute(
                ArgumentMatchers.<RedisScript<Long>>any(),
                eq(List.of(key, epochKey)),
                eq("2345678901234567890"),
                any(),
                eq("501"),
                any());

        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(key, epochKey)), any(), any(), any(), any(), any()))
                .thenReturn(List.of("-1", "501"));
        var reader = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(new SimpleMeterRegistry()));
        List<UserCoupon> hit = reader.listUnusedCoupons(1001L, now);
        assertEquals(1, hit.size());

        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(key, epochKey)), any(), any(), any(), any(), any()))
                .thenReturn(List.of("-1"));
        var emptyReader = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(new SimpleMeterRegistry()));
        assertTrue(emptyReader.listUnusedCoupons(1001L, now).isEmpty());
        verify(mapper, times(2)).selectList(any());

        cacheService.evictUnusedCoupons(null);
        cacheService.evictUnusedCoupons(1001L);
        verify(redis).execute(ArgumentMatchers.<RedisScript<Long>>any(), eq(List.of(key, epochKey)), eq("300"), any());
        verify(redis, never()).delete("wrong");
    }

    @Test
    @SuppressWarnings("unchecked")
    void listUnusedCouponsAndInvalidation_shouldPopulateEmptySentinelFallbackAndSwallowRedisErrors() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        UserCouponMapper mapper = mock(UserCouponMapper.class);
        UserCouponCacheService cacheService = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(new SimpleMeterRegistry()));

        LocalDateTime now = LocalDateTime.now();
        String key = RedisKey.userUnusedCouponZSet(1002L);
        String epochKey = RedisKey.userUnusedCouponEpoch(1002L);

        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(key, epochKey)), any(), any(), any(), any(), any()))
                .thenReturn(List.of("__MISS__", "2345678901234567890"));
        when(mapper.selectList(any())).thenReturn(List.of());
        assertTrue(cacheService.listUnusedCoupons(1002L, now).isEmpty());
        verify(redis).execute(
                ArgumentMatchers.<RedisScript<Long>>any(),
                eq(List.of(key, epochKey)),
                eq("2345678901234567890"),
                eq("60"),
                eq("-1"),
                any());

        UserCoupon coupon = new UserCoupon();
        coupon.setId(777L);
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(key, epochKey)), any(), any(), any(), any(), any()))
                .thenThrow(new RuntimeException("redis read fail"));
        when(mapper.selectList(any())).thenReturn(List.of(coupon));
        assertEquals(1, cacheService.listUnusedCoupons(1002L, now).size());

        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), eq(List.of(key, epochKey)), eq("300"), any()))
                .thenThrow(new RuntimeException("redis delete fail"));
        cacheService.evictUnusedCoupons(1002L);
    }

    @Test
    void anIncompleteEpochCannotBeUsedToRefillTheIndex() {
        var redis = mock(StringRedisTemplate.class);
        var registry = new SimpleMeterRegistry();
        var mapper = mock(UserCouponMapper.class);
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("__MISS__"));
        when(mapper.selectList(any())).thenReturn(List.of());
        assertTrue(cache.listUnusedCoupons(1004L, LocalDateTime.now()).isEmpty());
        verify(redis, times(1)).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class));
        assertEquals(1, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "invalid").counter().count());
    }

    @Test
    void databaseFailureOnCacheHitIsNotRetriedAsARedisFailure() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(new SimpleMeterRegistry()));
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any())).thenReturn(List.of("123"));
        when(mapper.selectList(any())).thenThrow(new IllegalStateException("database down"));
        assertThrows(IllegalStateException.class, () -> cache.listUnusedCoupons(77L, LocalDateTime.now()));
        verify(mapper).selectList(any());
    }

    @Test
    void evictionRequiresExistingTokensButAlwaysClearsTheIndexAndAcknowledgesTheEntireBatch() {
        var redis = mock(StringRedisTemplate.class);
        var cache = new UserCouponCacheService(redis, mock(UserCouponMapper.class),
                new CacheReadMetrics(new SimpleMeterRegistry()));
        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class)))
                .thenAnswer(call -> {
                    RedisScript<Long> script = call.getArgument(0);
                    List<String> keys = call.getArgument(1);
                    String commands = script.getScriptAsString();
                    assertTrue(commands.contains("'XX'"));
                    assertTrue(commands.indexOf("'XX'") < commands.indexOf("redis.call('DEL'"));
                    assertEquals(RedisKey.userUnusedCouponZSet(1L), keys.get(0));
                    assertEquals(RedisKey.userUnusedCouponEpoch(1L), keys.get(1));
                    if (keys.size() == 4) {
                        assertEquals(RedisKey.userUnusedCouponZSet(2L), keys.get(2));
                        assertEquals(RedisKey.userUnusedCouponEpoch(2L), keys.get(3));
                        assertTrue(commands.contains("return count"));
                    } else {
                        assertTrue(commands.contains("return 1"));
                    }
                    return (long) keys.size() / 2;
                });
        cache.evictIssuedWallet(1L);
        cache.evictRefundWallet(1L);
        cache.evictIssuedWallets(List.of(1L, 2L));
        verify(redis, times(3)).execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class));
    }

    @Test
    void refundEvictionRequiresRedisAcknowledgementAndCanRetry() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        UserCouponCacheService cache = new UserCouponCacheService(redis, mock(UserCouponMapper.class),
                new CacheReadMetrics(new SimpleMeterRegistry()));
        var keys = List.of(RedisKey.userUnusedCouponZSet(1003L), RedisKey.userUnusedCouponEpoch(1003L));
        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), eq(keys), eq("300"), any()))
                .thenThrow(new IllegalStateException("redis unavailable"))
                .thenReturn(null)
                .thenReturn(1L);
        assertThrows(IllegalStateException.class, () -> cache.evictRefundWallet(1003L));
        assertThrows(IllegalStateException.class, () -> cache.evictRefundWallet(1003L));
        cache.evictRefundWallet(1003L);
        verify(redis, times(3)).execute(ArgumentMatchers.<RedisScript<Long>>any(), eq(keys), eq("300"), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void largeOrMalformedIndexesUseOneUnrestrictedWalletQueryWithoutTruncatingTheQuote() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var metrics = new CacheReadMetrics(registry);
        var all = java.util.stream.LongStream.range(1, 501).mapToObj(id -> {
            var row = new UserCoupon();
            row.setId(id);
            return row;
        }).toList();
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("__DIRECT__"), List.of("1", "broken"), List.of("__MISS__", "2345678901234567890"));
        when(mapper.selectList(any())).thenReturn(all);
        for (int i = 0; i < 3; i++) {
            var cache = new UserCouponCacheService(redis, mapper, metrics);
            assertEquals(all, cache.listUnusedCoupons(11L, LocalDateTime.now()));
        }
        verify(mapper, times(3)).selectList(any());
        verify(redis, times(3)).execute(ArgumentMatchers.<RedisScript<List>>any(), eq(List.of(
                RedisKey.userUnusedCouponZSet(11L), RedisKey.userUnusedCouponEpoch(11L))), any(Object[].class));
        assertEquals(2, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "large").counter().count());
        assertEquals(1, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "invalid").counter().count());
    }

    @Test
    void singleGrantTakesTheSameDirectPathUntilANewInvalidation() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var reader = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var only = new UserCoupon();
        only.setId(145L);
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("145")).thenReturn(List.of("-1"));
        when(mapper.selectList(any())).thenReturn(List.of(only));
        var now = LocalDateTime.now();
        assertEquals(List.of(only), reader.listUnusedCoupons(18L, now));
        assertEquals(List.of(only), reader.listUnusedCoupons(18L, now));
        reader.evictUnusedCoupons(18L);
        assertTrue(reader.listUnusedCoupons(18L, now).isEmpty());
        verify(mapper, times(2)).selectList(any());
        assertEquals(1, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "direct").counter().count());
    }

    @Test
    void aRecentNonemptyWalletOnlyChangesTheReadPathAndNeverSuppliesPreviousRows() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var many = java.util.stream.LongStream.rangeClosed(1, 8).mapToObj(id -> {
            var item = new UserCoupon();
            item.setId(id);
            return item;
        }).toList();
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("__DIRECT__")).thenReturn(List.of("-1"));
        when(mapper.selectList(any())).thenReturn(many).thenReturn(List.of());
        var now = LocalDateTime.now();
        assertEquals(many, cache.listUnusedCoupons(9L, now));
        assertTrue(cache.listUnusedCoupons(10L, now).isEmpty());
        assertTrue(cache.listUnusedCoupons(9L, now).isEmpty());
        assertTrue(cache.listUnusedCoupons(9L, now).isEmpty());
        verify(mapper, times(2)).selectList(any());
        verify(redis, times(3)).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(Object[].class));
        assertEquals(1, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "direct").counter().count());
    }

    @Test
    void directWalletReadsHandleEmptyWalletsWithoutHintsAndKeepEvictionsWhenSwitchIsOff() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var environment = new MockEnvironment();
        environment.setActiveProfiles("redis-wallet-trial");
        cache.configureRedisWalletReads(environment);

        var coupon = new UserCoupon();
        coupon.setId(801L);
        when(mapper.selectList(any())).thenReturn(List.of(), List.of(coupon), List.of());
        var now = LocalDateTime.now();
        assertTrue(cache.listUnusedCoupons(77L, now).isEmpty());
        assertEquals(List.of(coupon), cache.listUnusedCoupons(77L, now));
        assertTrue(cache.listUnusedCoupons(77L, now).isEmpty());
        verifyNoInteractions(redis);
        assertEquals(3, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "direct").counter().count());
        assertEquals(3, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "database").counter().count());

        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class)))
                .thenReturn(1L, 2L);
        cache.evictUnusedCoupons(77L);
        cache.evictUnusedCouponsBatch(List.of(77L, 78L));
        verify(redis, times(2)).execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class));
        assertEquals(0, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "eviction_omitted").counter().count());
    }

    @Test
    void omitUnusedIndexEvictionFlagHasNoEffectOutsideDirectWalletReads() {
        var redis = mock(StringRedisTemplate.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mock(UserCouponMapper.class), new CacheReadMetrics(registry));
        var environment = new MockEnvironment()
                .withProperty("mall.coupon.redis-wallet.omit-unused-index-eviction", "true");
        cache.configureRedisWalletReads(environment);

        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class)))
                .thenReturn(1L, 2L);
        cache.evictUnusedCoupons(50L);
        cache.evictUnusedCouponsBatch(List.of(50L, 51L));
        verify(redis, times(2)).execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class));
        assertEquals(0, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "eviction_omitted").counter().count());
    }

    @Test
    void omitUnusedIndexEvictionSkipsOptionalRedisEvictionsCountsValidUsersAndPreservesStrongConfirmations() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var environment = new MockEnvironment()
                .withProperty("mall.coupon.redis-wallet.omit-unused-index-eviction", "true");
        environment.setActiveProfiles("redis-wallet-trial");
        cache.configureRedisWalletReads(environment);

        when(mapper.selectList(any())).thenReturn(List.of());
        assertTrue(cache.listUnusedCoupons(21L, LocalDateTime.now()).isEmpty());

        cache.evictUnusedCoupons(null);
        cache.evictUnusedCouponsBatch(null);
        cache.evictUnusedCouponsBatch(List.of());
        cache.evictUnusedCouponsBatch(Arrays.asList((Long) null));
        cache.evictUnusedCouponsBatch(Arrays.asList(null, null));
        cache.evictUnusedCoupons(21L);
        cache.evictUnusedCouponsBatch(List.of(22L));
        cache.evictUnusedCouponsBatch(Arrays.asList(23L, null, 23L, 24L));
        verifyNoInteractions(redis);
        assertEquals(4, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "eviction_omitted").counter().count());

        when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class)))
                .thenReturn(1L, 2L, 1L, null);
        cache.evictIssuedWallet(31L);
        cache.evictIssuedWallets(List.of(32L, 33L));
        cache.evictRefundWallet(34L);
        assertThrows(IllegalStateException.class, () -> cache.evictRefundWallet(35L));
        verify(redis, times(4)).execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any(Object[].class));
        assertEquals(4, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "eviction_omitted").counter().count());
    }

    @Test
    @SuppressWarnings("unchecked")
    void omittedOptionalEvictionsStillInvalidateLocalReadHints() {
        var redis = mock(StringRedisTemplate.class);
        var mapper = mock(UserCouponMapper.class);
        var registry = new SimpleMeterRegistry();
        var cache = new UserCouponCacheService(redis, mapper, new CacheReadMetrics(registry));
        var now = LocalDateTime.now();
        var coupon = new UserCoupon();
        coupon.setId(901L);
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(List.of("901"));
        when(mapper.selectList(any())).thenReturn(List.of(coupon));

        assertEquals(List.of(coupon), cache.listUnusedCoupons(41L, now));
        assertEquals(List.of(coupon), cache.listUnusedCoupons(42L, now));

        var omittedEnv = new MockEnvironment()
                .withProperty("mall.coupon.redis-wallet.omit-unused-index-eviction", "true");
        omittedEnv.setActiveProfiles("redis-wallet-trial");
        cache.configureRedisWalletReads(omittedEnv);
        cache.evictUnusedCoupons(41L);
        cache.evictUnusedCouponsBatch(Arrays.asList(42L, null, 42L));
        assertEquals(2, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "eviction_omitted").counter().count());

        cache.configureRedisWalletReads(new MockEnvironment());
        assertEquals(List.of(coupon), cache.listUnusedCoupons(41L, now));
        assertEquals(List.of(coupon), cache.listUnusedCoupons(42L, now));
        verify(redis, times(4)).execute(ArgumentMatchers.<RedisScript<List>>any(), anyList(), any(), any(), any(), any(), any());
        assertEquals(0, registry.get("mall.cache.events").tags("cache", "wallet", "outcome", "direct").counter().count());
    }
}
