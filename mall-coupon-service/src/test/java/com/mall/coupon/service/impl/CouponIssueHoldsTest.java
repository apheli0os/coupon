package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueHoldsTest {
    private final StringRedisTemplate redis = mock();
    private final HashOperations<String, String, String> hashes = mock();
    private final LuaScriptExecutor scripts = mock();
    private final CouponIssueMapper issues = mock();
    private final CouponTemplateMapper templates = mock();
    private final CouponIssueTransactions tx = mock();
    private final UserCouponCacheService cache = mock();
    private final CouponIssueHolds holds = new CouponIssueHolds(redis, scripts, issues, templates, tx, cache);
    private final AtomicReference<String> digest = new AtomicReference<>();
    private final AtomicReference<String> action = new AtomicReference<>();
    private long result;
    private static final long ID = 9_007_199_254_740_993L;
    private static final long OLD = 9_123_456_789_012_345_679L;
    private long takeoverResult;
    private int attempts;

    @BeforeEach
    void setup() {
        when(redis.<String, String>opsForHash()).thenReturn(hashes);
        when(tx.commit(any())).thenAnswer(call -> call.<Supplier<?>>getArgument(0).get());
        when(templates.findForPublish(18L)).thenReturn(new CouponTemplate());
        when(scripts.execute(eq("lua/coupon_issue_hold.lua"), anyList(), any(Object[].class))).thenAnswer(call -> {
            var args = (Object[]) call.getRawArguments()[2];
            action.set(String.valueOf(args[0]));
            assertEquals(ID, args[1]);
            digest.set(String.valueOf(args[3]));
            attempts++;
            if (args.length == 7) {
                assertEquals(OLD, args[6]);
                return List.of(takeoverResult, 1L);
            }
            return List.of(result, result == -6 ? OLD : 1L);
        });
        when(scripts.parse(anyList())).thenCallRealMethod();
    }

    private CouponIssue entry(boolean delivered) {
        return new CouponIssue(ID, 18, 13, null, "r-A", 1, "{}", "source", 0, delivered);
    }

    private void mark() {
        holds.reserve(entry(false), 2, 3);
        assertTrue(digest.get().matches("[0-9a-f]{64}"));
        when(hashes.get(RedisKey.couponClaimPayloads(18L), Long.toString(ID))).thenReturn("ISSUE:13:" + digest.get());
    }

    private void retryUnderLock() {
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            holds.reserve(entry(false), 2, 3);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void takeoverRequiresTheExactOrphanAndNeverRetriesAConflictTwice() {
        result = -6;
        retryUnderLock();
        var order = org.mockito.Mockito.inOrder(templates, issues);
        order.verify(templates).findForPublish(18L);
        order.verify(issues).find(OLD);
        assertEquals(2, attempts);
        takeoverResult = -6;
        assertThrows(BizException.class, this::retryUnderLock);
        assertEquals(4, attempts);
    }

    @Test
    void missingTransactionOrExistingIssueBlocksTakeover() {
        result = -6;
        assertThrows(DataIntegrityViolationException.class, () -> holds.reserve(entry(false), 2, 3));
        verify(issues, never()).find(OLD);
        when(issues.find(OLD)).thenReturn(new CouponIssue(OLD, 18, 13, null, "r-A", 1, "{}", "source", 0, false));
        assertThrows(DataIntegrityViolationException.class, this::retryUnderLock);
        verify(issues).find(OLD);
        assertEquals(2, attempts);
    }

    @Test
    void onlyAnUncommittedHoldMayBeReleasedUnderTheTemplateLock() {
        mark();
        result = 1;
        assertTrue(holds.recover(18, Long.toString(ID)));
        assertEquals("abort", action.get());
        var order = org.mockito.Mockito.inOrder(templates, issues);
        order.verify(templates).findForPublish(18L);
        order.verify(issues).find(ID);
        verify(cache, never()).evictIssuedWallet(13);
    }

    @Test
    void issuedButPendingDefersAndDeliveredRequiresSuccessfulCacheInvalidation() {
        mark();
        when(issues.find(ID)).thenReturn(entry(false), entry(true));
        assertTrue(holds.recover(18, Long.toString(ID)));
        verify(scripts).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_CLAIM_RETRY), anyList(), eq(Long.toString(ID)), eq(30_000));
        assertEquals("reserve", action.get());
        doThrow(new IllegalStateException("cache unreachable")).doNothing().when(cache).evictIssuedWallet(13L);
        assertThrows(IllegalStateException.class, () -> holds.recover(18, Long.toString(ID)));
        assertEquals("reserve", action.get());
        assertTrue(holds.recover(18, Long.toString(ID)));
        assertEquals("complete", action.get());
        verify(cache, times(2)).evictIssuedWallet(13L);
    }

    @Test
    void corruptionOrAmbiguityStopsCleanup() {
        assertFalse(holds.recover(18, "2"));
        when(hashes.get(any(), eq("2"))).thenReturn("{}", "ISSUE:bad");
        assertFalse(holds.recover(18, "2"));
        assertThrows(DataIntegrityViolationException.class, () -> holds.recover(18, "2"));
        mark();
        when(issues.find(ID)).thenReturn(new CouponIssue(ID, 18, 13, null, "R-A", 1, "{}", "origin", 0, true));
        assertThrows(DataIntegrityViolationException.class, () -> holds.recover(18, Long.toString(ID)));
        when(templates.findForPublish(18L)).thenReturn(null);
        assertThrows(DataIntegrityViolationException.class, () -> holds.recover(18, Long.toString(ID)));
        result = -5;
        assertThrows(DataIntegrityViolationException.class, () -> holds.finish(entry(true)));
    }

    @Test
    void scriptRefusalsAreMappedToSpecificBusinessCodes() {
        Map.of(-1, ResultCode.COUPON_NOT_STARTED, -2, ResultCode.COUPON_LIMIT_EXCEEDED, -3, ResultCode.COUPON_SOLD_OUT,
                -5, ResultCode.SYSTEM_ERROR, -4, ResultCode.SYSTEM_ERROR).forEach((code, expected) -> {
                    result = code;
                    assertEquals(expected.getCode(), assertThrows(BizException.class, () -> holds.reserve(entry(false), 2, 3)).getCode());
                });
    }

    @Test
    void batchReserveVerifiesOrphanTakeoverMapsRefusalsAndFinishesInOneCall() {
        var first = entry(false);
        var second = new CouponIssue(ID + 1, 18, 14, null, "r-B", 1, "{}", "source", 0, false);
        when(scripts.execute(eq("lua/coupon_issue_hold_batch.lua"), anyList(), any(Object[].class)))
                .thenReturn(List.of(-6L, 2L, OLD), List.of(0L, 1L, 2L), List.of(-2L, 2L, 0L), List.of(1L, 2L, 0L));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            holds.reserveBatch(List.of(first, second), 2, 3);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        verify(issues).find(OLD);
        var refusal = assertThrows(CouponIssueHolds.BatchRefusal.class,
                () -> holds.reserveBatch(List.of(first, second), 2, 3));
        assertEquals(second, refusal.issue());
        assertEquals(ResultCode.COUPON_LIMIT_EXCEEDED.getCode(), refusal.refusal().getCode());
        holds.finishBatch(18, List.of(first, second));
        verify(scripts, times(4)).execute(eq("lua/coupon_issue_hold_batch.lua"), anyList(), any(Object[].class));
    }
}
