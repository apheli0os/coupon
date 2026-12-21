package com.mall.coupon.job;

import com.mall.common.constants.RedisKey;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponStockReconcileJobTest {

    @Test
    @SuppressWarnings("unchecked")
    void reconcileSingle_shouldDebounceFirstRoundAutoFixSmallSecondRoundViaCasAndAlertLargeSecondRound()
            throws Exception {
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        HashOperations<String, String, String> hashes = mock(HashOperations.class);
        when(redis.<String, String>opsForHash()).thenReturn(hashes);
        when(hashes.size(RedisKey.couponClaimHash(100L))).thenReturn(0L);
        when(hashes.multiGet(RedisKey.couponClaimHash(100L), List.of("1001", "1002")))
                .thenReturn(Arrays.asList(null, null));
        Cursor<String> emptyCursor = mock(Cursor.class);
        when(emptyCursor.hasNext()).thenReturn(false);
        when(redis.scan(any(ScanOptions.class))).thenReturn(emptyCursor);
        RedissonClient redisson = mock(RedissonClient.class);
        RLock lock = mock(RLock.class);
        when(redisson.getLock(RedisKey.couponTemplateLock(100L))).thenReturn(lock);
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        BusinessMetrics metrics = mock(BusinessMetrics.class);

        CouponTemplate tpl = new CouponTemplate();
        tpl.setId(100L);
        tpl.setTotal(10);
        tpl.setReceived(2);
        tpl.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        tpl.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.selectById(100L)).thenReturn(tpl);

        when(userCouponMapper.countByTemplate(100L)).thenReturn(2L);
        when(valueOps.get(RedisKey.couponStock(100L))).thenReturn("7");
        when(valueOps.get(RedisKey.couponReconcilePending(100L))).thenReturn(null, "UNDER", "UNDER", "UNDER");
        when(userCouponMapper.pageClaimCounts(100L, null, 256)).thenReturn(List.of(
                Map.of("userId", 1001L, "cnt", 1L),
                Map.of("userId", 1002L, "cnt", 1L)));

        CouponStockReconcileJob job = new CouponStockReconcileJob(
                templateMapper, userCouponMapper, redis, redisson, luaExecutor, metrics, mock(CouponIssueMapper.class), 2L);

        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(valueOps).set(eq(RedisKey.couponReconcilePending(100L)), eq("UNDER"), any(Duration.class));
        verify(luaExecutor, never()).execute(any(), any(), any());

        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK), any(), any(Object[].class))).thenReturn(List.of(1L, 8L));
        when(luaExecutor.parse(List.of(1L, 8L))).thenReturn(new long[]{1L, 8L});

        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(metrics).recordCouponReconcileAutoFix();

        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK), any(), any(Object[].class))).thenReturn(List.of(0L, 0L));
        when(luaExecutor.parse(List.of(0L, 0L))).thenReturn(new long[]{0L, 0L});
        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(metrics, org.mockito.Mockito.times(1)).recordCouponReconcileAutoFix();

        tpl.setTotal(200);
        when(valueOps.get(RedisKey.couponStock(100L))).thenReturn("100");
        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(metrics).recordCouponReconcileAlert();
        verify(redis).delete(RedisKey.couponReconcilePending(100L));

        tpl.setTotal(10);
        when(hashes.size(RedisKey.couponClaimHash(100L))).thenReturn(2L);
        when(hashes.multiGet(RedisKey.couponClaimHash(100L), List.of("1001", "1002")))
                .thenReturn(List.of("1", "1"));
        when(valueOps.get(RedisKey.couponStock(100L))).thenReturn("8");
        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(redis, org.mockito.Mockito.times(2)).delete(RedisKey.couponReconcilePending(100L));

        when(hashes.size(RedisKey.couponClaimHash(100L))).thenReturn(1L);
        when(hashes.multiGet(RedisKey.couponClaimHash(100L), List.of("1001", "1002")))
                .thenReturn(Arrays.asList("2", null));
        when(valueOps.get(RedisKey.couponReconcilePending(100L))).thenReturn(null, "CLAIMS");
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK), any(), any(Object[].class)))
                .thenReturn(List.of(1L, 8L));
        job.reconcileSingle(tpl, LocalDateTime.now());
        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(valueOps).set(eq(RedisKey.couponReconcilePending(100L)), eq("CLAIMS"), any(Duration.class));
        verify(metrics, org.mockito.Mockito.times(2)).recordCouponReconcileAutoFix();
    }

    @Test
    @SuppressWarnings("unchecked")
    void reconcileSingle_shouldSkipInvalidStockInFlightTokensOrContestedLockAndIsolateBatchFailures()
            throws Exception {
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        Cursor<String> busyCursor = mock(Cursor.class);
        when(busyCursor.hasNext()).thenReturn(true, false);
        when(busyCursor.next()).thenReturn("legacy-token");
        when(valueOps.multiGet(List.of("legacy-token"))).thenReturn(List.of("PROCESSING:1"));
        when(redis.scan(any(ScanOptions.class))).thenReturn(busyCursor);
        RedissonClient redisson = mock(RedissonClient.class);
        RLock lock = mock(RLock.class);
        when(redisson.getLock(RedisKey.couponTemplateLock(100L))).thenReturn(lock);
        when(lock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true, false, true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        BusinessMetrics metrics = mock(BusinessMetrics.class);

        CouponTemplate tpl = new CouponTemplate();
        tpl.setId(100L);
        tpl.setTotal(10);
        tpl.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        tpl.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.selectById(100L)).thenReturn(tpl);

        CouponStockReconcileJob job = new CouponStockReconcileJob(
                templateMapper, userCouponMapper, redis, redisson, luaExecutor, metrics, mock(CouponIssueMapper.class), 50L);
        job.reconcileSingle(tpl, LocalDateTime.now());
        job.reconcileSingle(tpl, LocalDateTime.now());

        Cursor<String> emptyCursor = mock(Cursor.class);
        when(emptyCursor.hasNext()).thenReturn(false);
        when(redis.scan(any(ScanOptions.class))).thenReturn(emptyCursor);
        when(userCouponMapper.countByTemplate(100L)).thenReturn(1L);
        when(valueOps.get(RedisKey.couponStock(100L))).thenReturn("not-a-number");
        job.reconcileSingle(tpl, LocalDateTime.now());
        verify(redis).delete(RedisKey.couponReconcilePending(100L));
        verify(luaExecutor, never()).execute(any(), any(), any());

        RLock jobLock = mock(RLock.class);
        var keys = mock(org.redisson.api.RKeys.class);
        when(redisson.getKeys()).thenReturn(keys);
        when(keys.getKeysByPattern("coupon:{*}:token:*", 256)).thenReturn(List.of("coupon:{103}:token:7"));
        when(valueOps.multiGet(List.of("coupon:{103}:token:7"))).thenReturn(List.of("PROCESSING:7"));
        when(redisson.getLock(RedisKey.couponReconcileJobLock())).thenReturn(jobLock);
        when(jobLock.tryLock(0, TimeUnit.SECONDS)).thenReturn(true);
        when(jobLock.isHeldByCurrentThread()).thenReturn(true);
        CouponTemplate badTpl = new CouponTemplate();
        badTpl.setId(101L);
        CouponTemplate goodTpl = new CouponTemplate();
        goodTpl.setId(102L);
        var pendingTpl = new CouponTemplate();
        pendingTpl.setId(103L);
        when(templateMapper.selectList(any())).thenReturn(List.of(badTpl, goodTpl, pendingTpl));
        RLock badLock = mock(RLock.class);
        RLock goodLock = mock(RLock.class);
        when(redisson.getLock(RedisKey.couponTemplateLock(101L))).thenReturn(badLock);
        when(redisson.getLock(RedisKey.couponTemplateLock(102L))).thenReturn(goodLock);
        when(badLock.tryLock(0, TimeUnit.SECONDS)).thenThrow(new RuntimeException("redis err"));
        when(goodLock.tryLock(0, TimeUnit.SECONDS)).thenReturn(false);

        job.reconcileActiveTemplates();
        verify(keys).getKeysByPattern("coupon:{*}:token:*", 256);
        verify(redisson, never()).getLock(RedisKey.couponTemplateLock(103L));
        verify(goodLock).tryLock(0, TimeUnit.SECONDS);
    }
}
