package com.mall.coupon.job;

import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class CouponStockReviewTest {
    private static final long TEMPLATE = 17L;
    private static final String CLAIMS = RedisKey.couponClaimHash(TEMPLATE);
    private static final String STOCK = RedisKey.couponStock(TEMPLATE);
    private static final String REVISION = RedisKey.couponClaimRevision(TEMPLATE);
    private static final String STATUS = RedisKey.couponStatus(TEMPLATE);
    private static final String PENDING = RedisKey.couponReconcilePending(TEMPLATE);
    private static final String PAYLOAD = RedisKey.couponClaimPayloads(TEMPLATE);
    private static final LocalDateTime NOW = LocalDateTime.now();

    private final CouponTemplate template = new CouponTemplate();
    private final CouponTemplateMapper templates = mock();
    private final UserCouponMapper coupons = mock();
    private final StringRedisTemplate redis = mock();
    private final ValueOperations<String, String> values = mock();
    private final HashOperations<String, String, String> hashes = mock();
    private final RedissonClient locks = mock();
    private final RLock lock = mock();
    private final LuaScriptExecutor lua = mock();
    private final BusinessMetrics metrics = mock();
    private final CouponIssueMapper issues = mock(CouponIssueMapper.class);
    private final CouponStockReconcileJob job = new CouponStockReconcileJob(templates, coupons, redis, locks, lua, metrics, issues, 4);
    private final Map<String, String> cached = new LinkedHashMap<>();
    private final Map<Long, Long> persisted = new LinkedHashMap<>();

    @BeforeEach
    void prepareActiveTemplate() throws Exception {
        template.setId(TEMPLATE);
        template.setReceived(0);
        template.setTotal(300);
        template.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        template.setEndTime(NOW.plusDays(1));
        when(templates.selectById(TEMPLATE)).thenReturn(template);
        when(locks.getLock(RedisKey.couponTemplateLock(TEMPLATE))).thenReturn(lock);
        when(lock.tryLock(anyLong(), eq(TimeUnit.SECONDS))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);
        when(redis.opsForValue()).thenReturn(values);
        when(redis.<String, String>opsForHash()).thenReturn(hashes);
        when(values.get(REVISION)).thenReturn("start-revision");
        when(values.get(STATUS)).thenReturn(RedisKey.STATUS_RECONCILE);
        when(redis.scan(any(ScanOptions.class))).thenAnswer(inv -> cursor(List.of()));
        when(hashes.scan(eq(CLAIMS), any(ScanOptions.class))).thenAnswer(inv -> cursor(cached.entrySet()));
        when(hashes.size(CLAIMS)).thenAnswer(inv -> (long) cached.size());
        when(hashes.multiGet(eq(CLAIMS), anyCollection())).thenAnswer(inv ->
                inv.<Collection<String>>getArgument(1).stream().map(cached::get).toList());
        when(coupons.countByTemplate(TEMPLATE)).thenAnswer(inv -> persisted.values().stream().mapToLong(Long::longValue).sum());
        when(coupons.pageClaimCounts(eq(TEMPLATE), nullable(Long.class), eq(256))).thenAnswer(inv -> {
            Long after = inv.getArgument(1);
            return persisted.entrySet().stream().filter(e -> after == null || e.getKey() > after)
                    .sorted(Map.Entry.comparingByKey()).limit(256)
                    .map(e -> Map.<String, Object>of("userId", e.getKey(), "cnt", e.getValue())).toList();
        });
        when(coupons.existingClaimUsers(eq(TEMPLATE), anyList())).thenAnswer(inv ->
                inv.<List<Long>>getArgument(1).stream().filter(persisted::containsKey).toList());
        when(lua.parse(anyList())).thenCallRealMethod();
    }

    private static <T> Cursor<T> cursor(Collection<T> rows) {
        var iterator = rows.iterator();
        Cursor<T> cursor = mock();
        when(cursor.hasNext()).thenAnswer(inv -> iterator.hasNext());
        when(cursor.next()).thenAnswer(inv -> iterator.next());
        return cursor;
    }

    @Test
    void repairsQuotaOnlyAcrossPagesAndRemovesAnEntryWithNoGrantForThisTemplate() {
        LongStream.rangeClosed(1, 256).forEach(user -> {
            persisted.put(user, 1L);
            cached.put(Long.toString(user), "1");
        });
        persisted.put(300L, 2L);
        template.setReceived(258);
        cached.put("300", "1");
        cached.put("901", "1");
        when(values.get(STOCK)).thenReturn("42");
        when(values.get(PENDING)).thenReturn("CLAIMS");
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK), anyList(), any(Object[].class)))
                .thenReturn(List.of(1L, 42L));
        job.reconcileSingle(template, NOW);
        verify(coupons).pageClaimCounts(TEMPLATE, 256L, 256);
        verify(coupons, times(2)).existingClaimUsers(eq(TEMPLATE), anyList());
        var args = ArgumentCaptor.forClass(Object[].class);
        verify(lua).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK),
                eq(List.of(STOCK, CLAIMS, PENDING, PAYLOAD, REVISION, RedisKey.couponStockTotal(TEMPLATE),
                        RedisKey.couponClaimsDue(TEMPLATE), RedisKey.couponClaimRequests(TEMPLATE))), args.capture());
        Object[] actual = args.getValue();
        assertEquals("42", actual[0]);
        assertEquals("42", actual[1]);
        assertEquals("start-revision", actual[3]);
        assertEquals("300", actual[4]);
        assertEquals("__MISSING__", actual[5]);
        assertEquals(Map.of("300", "2", "901", "0"), Map.of(actual[6], actual[7], actual[8], actual[9]));
        verify(metrics).recordCouponReconcileAutoFix();
    }

    @Test
    void corruptedOrLargeUnownedClaimsCannotBeDeletedAutomatically() {
        when(values.get(STOCK)).thenReturn("300");
        when(values.get(PENDING)).thenReturn("CLAIMS");
        for (var invalid : List.of(Map.entry("bad-id", "1"), Map.entry("01", "1"), Map.entry("88", "NaN"),
                Map.entry("88", "-1"), Map.entry("88", "7"))) {
            cached.clear();
            cached.put(invalid.getKey(), invalid.getValue());
            job.reconcileSingle(template, NOW);
        }
        verify(metrics, times(5)).recordCouponReconcileAlert();
        verifyNoInteractions(lua);
    }

    @Test
    void stagedRepairStopsWhenANewClaimAppearsOrAnotherRevisionWins() {
        when(values.get(STOCK)).thenReturn("298");
        when(values.get(PENDING)).thenReturn("UNDER");
        when(redis.hasKey(PAYLOAD)).thenReturn(false, true);
        job.reconcileSingle(template, NOW);
        verifyNoInteractions(lua);
        when(redis.hasKey(PAYLOAD)).thenReturn(false);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_RECONCILE_STOCK), anyList(), any(Object[].class)))
                .thenAnswer(inv -> {
                    var arguments = (Object[]) inv.getRawArguments()[2];
                    assertEquals("start-revision", arguments[3]);
                    return List.of(0L, 0L);
                });
        job.reconcileSingle(template, NOW);
        verify(metrics, never()).recordCouponReconcileAutoFix();
        verify(redis, never()).delete(STOCK);
    }

    @Test
    void scansPastOneLegacyTokenPageAndRejectsAnUnreadableBatch() {
        List<String> keys = LongStream.rangeClosed(1, 257).mapToObj(i -> "legacy-" + i).toList();
        when(redis.scan(any(ScanOptions.class))).thenAnswer(inv -> cursor(keys));
        when(values.multiGet(keys.subList(0, 256))).thenReturn(Collections.nCopies(256, "CONSUMED:old"));
        when(values.multiGet(keys.subList(256, 257))).thenReturn(List.of("PROCESSING:257"));
        assertTrue(job.hasInFlightTokens(TEMPLATE));
        when(values.multiGet(keys.subList(0, 256))).thenReturn(null);
        assertTrue(job.hasInFlightTokens(TEMPLATE));
        when(redis.hasKey(PAYLOAD)).thenReturn(true);
        assertTrue(job.hasInFlightTokens(TEMPLATE));
        verify(redis, times(2)).scan(any(ScanOptions.class));
    }

    @Test
    void frozenTemplateReopensOnlyAfterTheDatabaseCountsAndRevisionAgree() {
        persisted.put(1L, 2L);
        cached.put("1", "2");
        template.setReceived(2);
        when(lua.execute(eq(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH), anyList(), any(Object[].class)))
                .thenReturn(List.of(0L, 0L), List.of(1L, 298L));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
        assertEquals(298, job.prepareReviewedStock(TEMPLATE));
        var args = ArgumentCaptor.forClass(Object[].class);
        verify(lua, times(2)).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH),
                eq(List.of(STOCK, STATUS, CLAIMS, PAYLOAD, RedisKey.couponClaimsDue(TEMPLATE), REVISION, RedisKey.couponStockTotal(TEMPLATE))), args.capture());
        Object[] command = args.getValue();
        assertEquals("restore", command[0]);
        assertEquals(298L, command[2]);
        assertEquals("start-revision", command[4]);
        assertEquals(300, command[5]);
        verify(lock, times(2)).unlock();
    }

    @Test
    void reviewedRecoveryRefusesUnfrozenOrInFlightTemplatesAndDisagreementWithLedger() {
        when(values.get(STATUS)).thenReturn("1", RedisKey.STATUS_RECONCILE);
        when(redis.hasKey(PAYLOAD)).thenReturn(true, false);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
        }
        persisted.put(1L, 2L);
        assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE));
        template.setReceived(2);
        assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE));
        template.setStatus(CouponEnums.TEMPLATE_ENDED);
        assertEquals(ResultCode.COUPON_ENDED.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
        when(templates.selectById(TEMPLATE)).thenReturn(null);
        assertEquals(ResultCode.COUPON_TEMPLATE_NOT_FOUND.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
        verifyNoInteractions(lua);
    }

    @Test
    void durablePendingOrUnverifiedBalanceForbidsIncreasingAvailableStock() {
        when(issues.pending(TEMPLATE)).thenReturn(1L);
        job.reconcileSingle(template, NOW);
        assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE));
        when(issues.pending(TEMPLATE)).thenReturn(0L);
        when(values.get(STOCK)).thenReturn("298");
        when(values.get(PENDING)).thenReturn("UNDER");
        template.setReceived(1);
        job.reconcileSingle(template, NOW);
        verify(metrics).recordCouponReconcileAlert();
        verifyNoInteractions(lua);
    }

    @Test
    void inconsistentDatabasePageOrUnreadableHashNeverProducesARepair() {
        template.setReceived(2);
        persisted.put(1L, 2L);
        cached.put("1", "2");
        when(values.get(PENDING)).thenReturn("CLAIMS");
        when(values.get(STOCK)).thenReturn("298");
        when(hashes.multiGet(CLAIMS, List.of("1"))).thenReturn(null, List.of(), List.of("bad"), List.of("0"), List.of("2"));
        for (int i = 0; i < 3; i++) {
            job.reconcileSingle(template, NOW);
        }
        persisted.put(1L, 15L);
        template.setReceived(15);
        when(values.get(STOCK)).thenReturn("285");
        job.reconcileSingle(template, NOW);
        persisted.put(1L, 2L);
        template.setReceived(3);
        when(coupons.countByTemplate(TEMPLATE)).thenReturn(3L, 2L);
        when(values.get(STOCK)).thenReturn("297", "298");
        job.reconcileSingle(template, NOW);
        template.setReceived(2);
        when(hashes.size(CLAIMS)).thenReturn(0L);
        job.reconcileSingle(template, NOW);
        verify(metrics, times(6)).recordCouponReconcileAlert();
        verifyNoInteractions(lua);
    }

    @Test
    void busyOrInterruptedReviewCannotUnlockAnotherOwner() throws Exception {
        when(lock.tryLock(3, TimeUnit.SECONDS)).thenReturn(false).thenThrow(new InterruptedException());
        try {
            assertEquals(ResultCode.LOCK_ACQUIRE_FAILED.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
            assertEquals(ResultCode.LOCK_ACQUIRE_FAILED.getCode(), assertThrows(BizException.class, () -> job.prepareReviewedStock(TEMPLATE)).getCode());
            assertTrue(Thread.currentThread().isInterrupted());
            verify(lock, never()).unlock();
            verifyNoInteractions(lua);
        } finally {
            Thread.interrupted();
        }
    }
}
