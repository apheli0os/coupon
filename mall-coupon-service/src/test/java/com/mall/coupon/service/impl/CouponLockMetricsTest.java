package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponLockPrefetch;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.PauseDetector;
import io.micrometer.core.instrument.noop.NoopTimer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.lang.reflect.Constructor;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Set;
import java.util.UUID;
import java.util.function.ToDoubleFunction;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponLockMetricsTest {

    private static final Set<String> ALLOWED_LABELS = Set.of("path", "outcome", "stage", "result", "scope", "le");
    private static final Pattern LABEL_KEY_PATTERN = Pattern.compile("([a-z_]+)=\"[^\"]*\"");
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");
    private static final Instant FIXED_INSTANT = Instant.parse("2026-12-20T08:00:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_INSTANT, SHANGHAI);

    private CouponSettlementMapper settlementMapper;
    private UserCouponMapper userCouponMapper;
    private IdGenerator idGenerator;
    private TransactionTemplate transactionTemplate;
    private OrderFeignClient orderFeignClient;
    private UserCouponCacheService userCouponCacheService;
    private PrometheusMeterRegistry prometheus;
    private CouponSettlementServiceImpl service;

    @BeforeEach
    void setUp() {
        settlementMapper = mock(CouponSettlementMapper.class);
        userCouponMapper = mock(UserCouponMapper.class);
        idGenerator = mock(IdGenerator.class);
        transactionTemplate = mock(TransactionTemplate.class);
        PlatformTransactionManager manager = mock(PlatformTransactionManager.class);
        when(transactionTemplate.getTransactionManager()).thenReturn(manager);
        when(manager.getTransaction(any())).thenAnswer(inv -> mock(TransactionStatus.class));
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(mock(TransactionStatus.class));
        });
        orderFeignClient = mock(OrderFeignClient.class);
        userCouponCacheService = mock(UserCouponCacheService.class);
        prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        service = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, FIXED_CLOCK, prometheus);
    }

    @AfterEach
    void tearDown() {
        prometheus.close();
    }

    @Test
    void lockSuccessExportsPrometheusStagesWithStrictlyBoundedLabels() {
        long userId = 990011223344L;
        long couponId = 880011223344L;
        String orderId = "ORD-SENSITIVE-SECRET-001";
        UserCoupon coupon = unusedCoupon(couponId, userId);
        when(settlementMapper.selectByOrderAndCoupon(userId, orderId, couponId)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(couponId), eq(userId), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(770011L);
        when(userCouponMapper.lockCoupon(eq(couponId), eq(userId), eq(orderId), any())).thenReturn(1);

        CouponLockResult result = service.lockCoupon(request(userId, orderId, couponId, new BigDecimal("500.00")));
        assertEquals(new BigDecimal("50.00"), result.getDiscountAmount());
        assertEquals(new BigDecimal("450.00"), result.getPayAmount());

        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "locked"));
        assertEquals(1L, timerCount("mall.coupon.lock.latency", "path", "lock"));
        assertEquals(1.0, counterValue("mall.coupon.lock.tx.scope", "scope", "standalone"));
        assertEquals(1.0, stageCounter("lookup_existing", "miss"));
        assertEquals(1.0, stageCounter("load_coupon", "hit"));
        assertEquals(1.0, stageCounter("tx_execute", "ok"));
        assertEquals(1.0, stageCounter("tx_insert", "ok"));
        assertEquals(1.0, stageCounter("tx_cas", "ok"));
        assertEquals(1.0, stageCounter("tx_non_sql", "ok"));
        assertEquals(1.0, stageCounter("post_commit_evict", "ok"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "combined_prefetch"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "replay_load"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "load_coupon_owner_check"));

        String scraped = prometheus.scrape();
        assertScrapedMetric(scraped, "mall_coupon_lock_latency_seconds_bucket", "path=\"lock\"", "le=\"0.1\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_latency_seconds_sum", "path=\"lock\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_seconds_count", "stage=\"tx_execute\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_seconds_sum", "stage=\"tx_execute\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_seconds_count", "stage=\"tx_insert\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_seconds_count", "stage=\"tx_cas\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_seconds_count", "stage=\"tx_non_sql\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_stage_calls_total", "result=\"ok\"", "stage=\"post_commit_evict\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_requests_total", "outcome=\"locked\"");
        assertScrapedMetric(scraped, "mall_coupon_lock_tx_scope_total", "scope=\"standalone\"");
        assertEquals(0.0, gaugeValue(prometheus, "mall.coupon.lock.combined_prefetch"));
        assertTrue(scraped.contains("mall_coupon_lock_combined_prefetch 0.0"));
        assertFalse(scraped.contains(Long.toString(userId)));
        assertFalse(scraped.contains(Long.toString(couponId)));
        assertFalse(scraped.contains(orderId));
        assertOnlyAllowedLabels(scraped);
    }

    @Test
    void replayAndConflictPathsRecordDistinctStagesWithoutEnteringTransaction() {
        UserCoupon coupon = unusedCoupon(502L, 1001L);
        CouponSettlement locked = settlement(7002L, 1001L, "ORD-REPLAY", 502L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-REPLAY", 502L)).thenReturn(locked);
        when(userCouponMapper.selectByIdAndUser(502L, 1001L)).thenReturn(coupon);

        CouponLockResult replayed = service.lockCoupon(request(1001L, "ORD-REPLAY", 502L, new BigDecimal("500.00")));
        assertEquals(new BigDecimal("50.00"), replayed.getDiscountAmount());
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "replayed"));
        assertEquals(1L, timerCount("mall.coupon.lock.latency", "path", "replay"));
        assertEquals(1.0, stageCounter("lookup_existing", "hit"));
        assertEquals(1.0, stageCounter("replay_load", "hit"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_execute"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));

        CouponSettlement cancelled = settlement(7003L, 1001L, "ORD-CANCEL", 503L, CouponEnums.SETTLEMENT_CANCELLED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CANCEL", 503L)).thenReturn(cancelled);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-CANCEL", 503L, BigDecimal.TEN))).getCode());

        CouponSettlement dangling = settlement(7004L, 1001L, "ORD-DANGLING", 504L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DANGLING", 504L)).thenReturn(dangling);
        when(userCouponMapper.selectByIdAndUser(504L, 1001L)).thenReturn(null);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-DANGLING", 504L, BigDecimal.TEN))).getCode());

        assertEquals(2.0, counterValue("mall.coupon.lock.requests", "outcome", "conflict"));
        assertEquals(1.0, stageCounter("replay_load", "miss"));
        assertEquals(2L, timerCount("mall.coupon.lock.latency", "path", "rejected"));
    }

    @Test
    void invalidInputSkipsDatabaseAndRecordsInvalidInputOutcome() {
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(null)).getCode());
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "   ", 501L, BigDecimal.TEN))).getCode());
        CouponLockRequest missingAmount = request(1001L, "ORD-NO-AMT", 501L, null);
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(missingAmount)).getCode());

        assertEquals(3.0, counterValue("mall.coupon.lock.requests", "outcome", "invalid_input"));
        assertEquals(3L, timerCount("mall.coupon.lock.latency", "path", "rejected"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "lookup_existing"));
        verify(settlementMapper, never()).selectByOrderAndCoupon(any(), any(), any());
        verify(userCouponMapper, never()).selectForLock(any(), any(), any());
    }

    @Test
    void businessRejectionsAndOwnerCheckFallbackAreClassifiedWithoutSensitiveText() {
        when(userCouponMapper.selectForLock(eq(601L), eq(1001L), any())).thenReturn(null);
        when(userCouponMapper.selectById(601L)).thenReturn(unusedCoupon(601L, 2002L));
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-OW", 601L, BigDecimal.TEN))).getCode());

        when(userCouponMapper.selectForLock(eq(602L), eq(1001L), any())).thenReturn(null);
        when(userCouponMapper.selectById(602L)).thenReturn(null);
        assertEquals(ResultCode.NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-NF", 602L, BigDecimal.TEN))).getCode());

        UserCoupon otherMerchant = unusedCoupon(603L, 1001L);
        otherMerchant.setMerchantId(99L);
        CouponLockRequest mismatch = request(1001L, "ORD-MM", 603L, BigDecimal.TEN);
        mismatch.setMerchantId(100L);
        when(userCouponMapper.selectForLock(eq(603L), eq(1001L), any())).thenReturn(otherMerchant);
        assertEquals(ResultCode.COUPON_MERCHANT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(mismatch)).getCode());

        UserCoupon expired = unusedCoupon(604L, 1001L);
        expired.setDeadlineReached(true);
        when(userCouponMapper.selectForLock(eq(604L), eq(1001L), any())).thenReturn(expired);
        when(userCouponMapper.expireUnusedCoupon(eq(604L), eq(1001L), any())).thenReturn(1);
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-EXP", 604L, BigDecimal.TEN))).getCode());

        UserCoupon locked = unusedCoupon(605L, 1001L);
        locked.setStatus(CouponEnums.COUPON_LOCKED);
        when(userCouponMapper.selectForLock(eq(605L), eq(1001L), any())).thenReturn(locked);
        assertEquals(ResultCode.COUPON_LOCKED.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-LK", 605L, BigDecimal.TEN))).getCode());

        UserCoupon used = unusedCoupon(606L, 1001L);
        used.setStatus(CouponEnums.COUPON_USED);
        when(userCouponMapper.selectForLock(eq(606L), eq(1001L), any())).thenReturn(used);
        assertEquals(ResultCode.COUPON_ALREADY_USED.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-US", 606L, BigDecimal.TEN))).getCode());

        UserCoupon highThreshold = unusedCoupon(607L, 1001L);
        highThreshold.setThreshold(new BigDecimal("1000.00"));
        when(userCouponMapper.selectForLock(eq(607L), eq(1001L), any())).thenReturn(highThreshold);
        assertEquals(ResultCode.COUPON_THRESHOLD_NOT_MET.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ORD-PR", 607L, new BigDecimal("100.00")))).getCode());

        assertEquals(2.0, stageCounter("load_coupon", "miss"));
        assertEquals(1.0, stageCounter("load_coupon_owner_check", "hit"));
        assertEquals(1.0, stageCounter("load_coupon_owner_check", "miss"));
        assertEquals(1.0, stageCounter("expire_touch", "ok"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "not_owned"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "not_found"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "merchant_mismatch"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "expired"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "coupon_locked"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "already_used"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "pricing_rejected"));
    }

    @Test
    void concurrentDuplicateKeyAndLostCasReplayReuseLoadedCouponWithoutSecondSelect() {
        UserCoupon dupCoupon = unusedCoupon(701L, 1001L);
        CouponSettlement dupWinner = settlement(9001L, 1001L, "ORD-DUP", 701L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DUP", 701L)).thenReturn(null, dupWinner);
        when(userCouponMapper.selectForLock(eq(701L), eq(1001L), any())).thenReturn(dupCoupon);
        when(idGenerator.nextId()).thenReturn(9001L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));

        CouponLockResult dupResult = service.lockCoupon(request(1001L, "ORD-DUP", 701L, new BigDecimal("500.00")));
        assertEquals(new BigDecimal("50.00"), dupResult.getDiscountAmount());

        UserCoupon casCoupon = unusedCoupon(702L, 1001L);
        CouponSettlement casWinner = settlement(9999L, 1001L, "ORD-CAS", 702L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CAS", 702L)).thenReturn(null, casWinner);
        when(userCouponMapper.selectForLock(eq(702L), eq(1001L), any())).thenReturn(casCoupon);
        when(idGenerator.nextId()).thenReturn(9002L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenReturn(1);
        when(userCouponMapper.lockCoupon(eq(702L), eq(1001L), eq("ORD-CAS"), any())).thenReturn(0);

        CouponLockResult casResult = service.lockCoupon(request(1001L, "ORD-CAS", 702L, new BigDecimal("500.00")));
        assertEquals(new BigDecimal("50.00"), casResult.getDiscountAmount());

        UserCoupon dupMissingCoupon = unusedCoupon(703L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-DUP-MISS", 703L)).thenReturn(null, (CouponSettlement) null);
        when(userCouponMapper.selectForLock(eq(703L), eq(1001L), any())).thenReturn(dupMissingCoupon);
        when(idGenerator.nextId()).thenReturn(9003L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class,
                        () -> service.lockCoupon(request(1001L, "ORD-DUP-MISS", 703L, new BigDecimal("500.00")))).getCode());

        verify(userCouponMapper, never()).selectByIdAndUser(701L, 1001L);
        verify(userCouponMapper, never()).selectByIdAndUser(702L, 1001L);
        verify(userCouponMapper, never()).selectByIdAndUser(703L, 1001L);
        assertEquals(2.0, stageCounter("tx_execute", "duplicate_key"));
        assertEquals(1.0, stageCounter("tx_execute", "miss"));
        assertEquals(2.0, stageCounter("tx_insert", "duplicate_key"));
        assertEquals(1.0, stageCounter("tx_insert", "ok"));
        assertEquals(1.0, stageCounter("tx_cas", "miss"));
        assertEquals(0.0, stageCounter("tx_cas", "ok"));
        assertEquals(2.0, stageCounter("tx_non_sql", "duplicate_key"));
        assertEquals(1.0, stageCounter("tx_non_sql", "miss"));
        assertEquals(2.0, stageCounter("concurrent_recheck", "hit"));
        assertEquals(1.0, stageCounter("concurrent_recheck", "miss"));
        assertEquals(2.0, counterValue("mall.coupon.lock.requests", "outcome", "race_replayed"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "conflict"));
        assertEquals(2L, timerCount("mall.coupon.lock.latency", "path", "race"));
        assertEquals(1L, timerCount("mall.coupon.lock.latency", "path", "rejected"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "replay_load"));
    }

    @Test
    void transactionAndUnexpectedExceptionsAreRethrownVerbatimWithStageAttribution() {
        UserCoupon coupon = unusedCoupon(801L, 1001L);
        TransactionSystemException txFailure = new TransactionSystemException("commit-secret-host-info");
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-TXERR", 801L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(801L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(8001L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenAnswer(inv -> {
            CouponSettlement row = inv.getArgument(0);
            if ("ORD-TXERR".equals(row.getOrderId())) {
                throw txFailure;
            }
            return 1;
        });

        TransactionSystemException caughtTx = assertThrows(
                TransactionSystemException.class,
                () -> service.lockCoupon(request(1001L, "ORD-TXERR", 801L, new BigDecimal("500.00"))));
        assertSame(txFailure, caughtTx);
        assertEquals(1.0, stageCounter("tx_execute", "error"));
        assertEquals(1.0, stageCounter("tx_insert", "error"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_cas"));
        assertEquals(1.0, stageCounter("tx_non_sql", "error"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "tx_error"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));

        RuntimeException lookupFailure = new RuntimeException("db-secret-msg");
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-LKERR", 802L)).thenThrow(lookupFailure);
        assertSame(lookupFailure, assertThrows(RuntimeException.class,
                () -> service.lockCoupon(request(1001L, "ORD-LKERR", 802L, new BigDecimal("500.00")))));
        assertEquals(1.0, stageCounter("lookup_existing", "error"));

        UserCoupon evictCoupon = unusedCoupon(803L, 1001L);
        RuntimeException evictFailure = new RuntimeException("redis-secret-msg");
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-EVERR", 803L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(803L), eq(1001L), any())).thenReturn(evictCoupon);
        when(idGenerator.nextId()).thenReturn(8003L);
        when(userCouponMapper.lockCoupon(eq(803L), eq(1001L), eq("ORD-EVERR"), any())).thenReturn(1);
        doThrow(evictFailure).when(userCouponCacheService).evictUnusedCoupons(1001L);
        assertSame(evictFailure, assertThrows(RuntimeException.class,
                () -> service.lockCoupon(request(1001L, "ORD-EVERR", 803L, new BigDecimal("500.00")))));
        assertEquals(1.0, stageCounter("post_commit_evict", "error"));
        assertEquals(2.0, counterValue("mall.coupon.lock.requests", "outcome", "system_error"));
        assertEquals(3L, timerCount("mall.coupon.lock.latency", "path", "error"));

        String scraped = prometheus.scrape();
        assertFalse(scraped.contains("commit-secret-host-info"));
        assertFalse(scraped.contains("db-secret-msg"));
        assertFalse(scraped.contains("redis-secret-msg"));
    }

    @Test
    void resultBuildFailureDoesNotRecordFalseLockSuccessOrEvictCache() {
        UserCoupon coupon = spy(unusedCoupon(850L, 1001L));
        AtomicInteger productReads = new AtomicInteger();
        IllegalStateException buildFailure = new IllegalStateException("result-build-boom");
        when(coupon.getProductCode()).thenAnswer(inv -> {
            if (productReads.incrementAndGet() >= 2) {
                throw buildFailure;
            }
            return null;
        });
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-BUILD-ERR", 850L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(850L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(8501L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenReturn(1);
        when(userCouponMapper.lockCoupon(eq(850L), eq(1001L), eq("ORD-BUILD-ERR"), any())).thenReturn(1);

        assertSame(buildFailure, assertThrows(IllegalStateException.class,
                () -> service.lockCoupon(request(1001L, "ORD-BUILD-ERR", 850L, new BigDecimal("500.00")))));
        assertEquals(1.0, stageCounter("tx_execute", "ok"));
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));
        assertEquals(0.0, counterValue("mall.coupon.lock.requests", "outcome", "locked"));
        assertEquals(0L, timerCount("mall.coupon.lock.latency", "path", "lock"));
        assertEquals(1.0, counterValue("mall.coupon.lock.requests", "outcome", "system_error"));
        assertEquals(1L, timerCount("mall.coupon.lock.latency", "path", "error"));
        verify(userCouponCacheService, never()).evictUnusedCoupons(1001L);
    }

    @Test
    void concurrentMismatchedSettlementIsRejectedWithoutReusingOrQueryingWallet() {
        when(idGenerator.nextId()).thenReturn(9501L, 9502L, 9503L, 9504L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));

        stubRaceMismatch(861L, 1001L, "ORD-MISMATCH-USER", 99L,
                settlement(9601L, 2002L, "ORD-MISMATCH-USER", 861L, CouponEnums.SETTLEMENT_LOCKED), 99L);
        stubRaceMismatch(862L, 1001L, "ORD-MISMATCH-ORDER", 99L,
                settlement(9602L, 1001L, "ORD-OTHER", 862L, CouponEnums.SETTLEMENT_LOCKED), 99L);
        stubRaceMismatch(863L, 1001L, "ORD-MISMATCH-COUPON", 99L,
                settlement(9603L, 1001L, "ORD-MISMATCH-COUPON", 999L, CouponEnums.SETTLEMENT_LOCKED), 99L);
        CouponSettlement merchantMismatch = settlement(9604L, 1001L, "ORD-MISMATCH-ISSUER", 864L, CouponEnums.SETTLEMENT_LOCKED);
        merchantMismatch.setIssuerMerchantId(99L);
        stubRaceMismatch(864L, 1001L, "ORD-MISMATCH-ISSUER", 99L, merchantMismatch, null);

        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(), assertThrows(BizException.class,
                () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-MISMATCH-USER", 861L, 99L))).getCode());
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(), assertThrows(BizException.class,
                () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-MISMATCH-ORDER", 862L, 99L))).getCode());
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(), assertThrows(BizException.class,
                () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-MISMATCH-COUPON", 863L, 99L))).getCode());
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(), assertThrows(BizException.class,
                () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-MISMATCH-ISSUER", 864L, 99L))).getCode());

        verify(userCouponMapper, never()).selectByIdAndUser(any(), any());
        assertEquals(4.0, counterValue("mall.coupon.lock.requests", "outcome", "conflict"));
        assertEquals(0.0, counterValue("mall.coupon.lock.requests", "outcome", "race_replayed"));
    }

    @Test
    void allExistingAndSpringConstructorsRemainCompatible() {
        UserCoupon coupon = unusedCoupon(911L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(eq(1001L), any(), eq(911L))).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(911L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(9110L, 9111L, 9112L, 9113L, 9114L, 9115L, 9116L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenReturn(1);
        when(userCouponMapper.lockCoupon(eq(911L), eq(1001L), any(), any())).thenReturn(1);

        CouponSettlementServiceImpl sixArg = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient, userCouponCacheService);
        assertEquals(new BigDecimal("50.00"),
                sixArg.lockCoupon(request(1001L, "ORD-C1", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        CouponSettlementServiceImpl clockArg = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient, userCouponCacheService, FIXED_CLOCK);
        assertEquals(new BigDecimal("50.00"),
                clockArg.lockCoupon(request(1001L, "ORD-C2", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        CouponSettlementServiceImpl meterArg = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient, userCouponCacheService, prometheus);
        assertEquals(new BigDecimal("50.00"),
                meterArg.lockCoupon(request(1001L, "ORD-C3", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        CouponSettlementServiceImpl nullMeterArg = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, (MeterRegistry) null);
        assertEquals(new BigDecimal("50.00"),
                nullMeterArg.lockCoupon(request(1001L, "ORD-C4", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        CouponSettlementServiceImpl clockMeterArg = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, FIXED_CLOCK, prometheus);
        assertEquals(new BigDecimal("50.00"),
                clockMeterArg.lockCoupon(request(1001L, "ORD-C5", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> activeProvider = mock(ObjectProvider.class);
        when(activeProvider.getIfAvailable()).thenReturn(prometheus);
        CouponSettlementServiceImpl springActive = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, null, activeProvider);
        assertEquals(new BigDecimal("50.00"),
                springActive.lockCoupon(request(1001L, "ORD-C6", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> emptyProvider = mock(ObjectProvider.class);
        when(emptyProvider.getIfAvailable()).thenReturn(null);
        CouponSettlementServiceImpl springEmpty = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, null, emptyProvider);
        assertEquals(new BigDecimal("50.00"),
                springEmpty.lockCoupon(request(1001L, "ORD-C7", 911L, new BigDecimal("500.00"))).getDiscountAmount());

        assertEquals(3.0, counterValue("mall.coupon.lock.requests", "outcome", "locked"));
    }

    @Test
    void failingOrMissingMeterRegistryNeverBreaksBusinessOrExceptions() {
        MeterRegistry failingAtRecord = new SimpleMeterRegistry() {
            @Override
            protected Timer newTimer(Meter.Id id, DistributionStatisticConfig config, PauseDetector pauseDetector) {
                return new NoopTimer(id) {
                    @Override
                    public void record(long amount, TimeUnit unit) {
                        throw new IllegalStateException("metrics-record-boom");
                    }
                };
            }

            @Override
            protected Counter newCounter(Meter.Id id) {
                return new Counter() {
                    @Override
                    public void increment(double amount) {
                        throw new IllegalStateException("metrics-counter-boom");
                    }

                    @Override
                    public double count() {
                        return 0;
                    }

                    @Override
                    public Id getId() {
                        return id;
                    }
                };
            }
        };
        CouponSettlementServiceImpl resilient = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, FIXED_CLOCK, failingAtRecord);

        UserCoupon coupon = unusedCoupon(901L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-RESIL", 901L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(901L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(9101L);
        when(userCouponMapper.lockCoupon(eq(901L), eq(1001L), eq("ORD-RESIL"), any())).thenReturn(1);

        CouponLockResult result = resilient.lockCoupon(request(1001L, "ORD-RESIL", 901L, new BigDecimal("500.00")));
        assertEquals(new BigDecimal("50.00"), result.getDiscountAmount());

        MeterRegistry failingAtRegister = new SimpleMeterRegistry() {
            @Override
            protected Timer newTimer(Meter.Id id, DistributionStatisticConfig config, PauseDetector pauseDetector) {
                throw new IllegalStateException("register-boom");
            }

            @Override
            protected Counter newCounter(Meter.Id id) {
                throw new IllegalStateException("counter-register-boom");
            }

            @Override
            protected <T> Gauge newGauge(Meter.Id id, T obj, ToDoubleFunction<T> valueFunction) {
                throw new IllegalStateException("gauge-register-boom");
            }
        };
        CouponSettlementServiceImpl initResilient = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, failingAtRegister);
        assertEquals(new BigDecimal("50.00"),
                initResilient.lockCoupon(request(1001L, "ORD-RESIL", 901L, new BigDecimal("500.00"))).getDiscountAmount());

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> throwingProvider = mock(ObjectProvider.class);
        when(throwingProvider.getIfAvailable()).thenThrow(new IllegalStateException("provider-boom"));
        CouponSettlementServiceImpl springNullSafe = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, null, throwingProvider);
        assertEquals(ResultCode.PARAM_ERROR.getCode(),
                assertThrows(BizException.class, () -> springNullSafe.lockCoupon(null)).getCode());

        CouponSettlementServiceImpl noRegistry = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, (MeterRegistry) null);
        assertEquals(new BigDecimal("50.00"),
                noRegistry.lockCoupon(request(1001L, "ORD-RESIL", 901L, new BigDecimal("500.00"))).getDiscountAmount());
    }

    @Test
    void joinedOuterTransactionRecordsEvictionAndExpirationOnlyAfterOuterOutcome() {
        DriverManagerDataSource source = new DriverManagerDataSource(
                "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
                "sa", "");
        JdbcTemplate jdbc = new JdbcTemplate(source);
        jdbc.execute("""
                CREATE TABLE user_coupon (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, template_id BIGINT NOT NULL, merchant_id BIGINT,
                  coupon_name VARCHAR(128), type INT, discount_value DECIMAL(12,2), max_discount_amount DECIMAL(12,2),
                  threshold DECIMAL(12,2), target INT, product_code VARCHAR(64), status INT NOT NULL,
                  order_id VARCHAR(64), use_time DATETIME, expire_time DATETIME NOT NULL, create_time DATETIME, update_time DATETIME
                )
                """);
        jdbc.execute("""
                CREATE TABLE coupon_settlement (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, order_id VARCHAR(64) NOT NULL,
                  user_coupon_id BIGINT NOT NULL, template_id BIGINT NOT NULL,
                  issuer_merchant_id BIGINT, order_merchant_id BIGINT, status INT NOT NULL, refund_id VARCHAR(96),
                  order_amount DECIMAL(12,2), discount_amount DECIMAL(12,2), pay_amount DECIMAL(12,2),
                  lock_time DATETIME, settle_time DATETIME, create_time DATETIME, update_time DATETIME,
                  UNIQUE (order_id, user_coupon_id)
                )
                """);
        LocalDateTime future = LocalDateTime.of(2099, 1, 1, 0, 0);
        LocalDateTime past = LocalDateTime.of(2000, 1, 1, 0, 0);
        jdbc.update("""
                INSERT INTO user_coupon (id, user_id, template_id, merchant_id, type, discount_value, status, expire_time)
                VALUES (1, 7, 1, 9, 1, 10, 0, ?), (2, 7, 1, 9, 1, 10, 0, ?)
                """, future, past);

        MybatisConfiguration configuration = new MybatisConfiguration(
                new Environment("metrics", new SpringManagedTransactionFactory(), source));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(UserCouponMapper.class);
        configuration.addMapper(CouponSettlementMapper.class);
        SqlSessionTemplate session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(configuration));
        TransactionTemplate txTemplate = new TransactionTemplate(new DataSourceTransactionManager(source));
        AtomicLong seq = new AtomicLong();
        IdGenerator ids = mock(IdGenerator.class);
        when(ids.nextId()).thenAnswer(inv -> seq.incrementAndGet());
        CouponSettlementServiceImpl dbService = new CouponSettlementServiceImpl(
                session.getMapper(CouponSettlementMapper.class),
                session.getMapper(UserCouponMapper.class),
                ids, txTemplate, mock(OrderFeignClient.class), userCouponCacheService, FIXED_CLOCK, prometheus);

        CouponLockRequest req = request(7L, "ORD-JOINED", 1L, new BigDecimal("100.00"));
        req.setMerchantId(9L);
        txTemplate.executeWithoutResult(tx -> {
            dbService.lockCoupon(req);
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_execute"));
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_insert"));
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_cas"));
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "tx_non_sql"));
            assertEquals(0.0, counterValue("mall.coupon.lock.tx.scope", "scope", "joined"));
            tx.setRollbackOnly();
        });
        assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));
        assertEquals(1.0, counterValue("mall.coupon.lock.tx.scope", "scope", "joined"));
        assertEquals(1.0, stageCounter("tx_execute", "ok"));
        assertEquals(1.0, stageCounter("tx_insert", "ok"));
        assertEquals(1.0, stageCounter("tx_cas", "ok"));
        assertEquals(1.0, stageCounter("tx_non_sql", "ok"));

        txTemplate.executeWithoutResult(tx -> {
            dbService.lockCoupon(req);
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "post_commit_evict"));
        });
        assertEquals(1.0, stageCounter("post_commit_evict", "ok"));
        assertEquals(2.0, counterValue("mall.coupon.lock.tx.scope", "scope", "joined"));

        CouponLockRequest expiredReq = request(7L, "ORD-JOINED-EXP", 2L, new BigDecimal("100.00"));
        expiredReq.setMerchantId(9L);
        txTemplate.executeWithoutResult(tx -> {
            assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                    assertThrows(BizException.class, () -> dbService.lockCoupon(expiredReq)).getCode());
            assertEquals(0L, timerCount("mall.coupon.lock.stage", "stage", "expire_touch"));
        });
        assertEquals(1.0, stageCounter("expire_touch", "ok"));
        assertEquals(CouponEnums.COUPON_EXPIRED,
                jdbc.queryForObject("SELECT status FROM user_coupon WHERE id = 2 AND user_id = 7", Integer.class));
    }

    @Test
    void earlyAndConcurrentReplayVerifyWalletIdentityMerchantTemplateAndCaseSensitiveOrder() {
        CouponSettlement earlyValid = settlement(9701L, 1001L, "ORD-EARLY", 951L, CouponEnums.SETTLEMENT_LOCKED);
        earlyValid.setIssuerMerchantId(9L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-EARLY", 951L)).thenReturn(earlyValid);

        UserCoupon wrongId = unusedCoupon(999L, 1001L);
        wrongId.setMerchantId(9L);
        when(userCouponMapper.selectByIdAndUser(951L, 1001L)).thenReturn(wrongId);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-EARLY", 951L, 9L))).getCode());

        UserCoupon wrongUser = unusedCoupon(951L, 2002L);
        wrongUser.setMerchantId(9L);
        when(userCouponMapper.selectByIdAndUser(951L, 1001L)).thenReturn(wrongUser);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-EARLY", 951L, 9L))).getCode());

        UserCoupon wrongMerchant = unusedCoupon(951L, 1001L);
        wrongMerchant.setMerchantId(8L);
        when(userCouponMapper.selectByIdAndUser(951L, 1001L)).thenReturn(wrongMerchant);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-EARLY", 951L, 9L))).getCode());

        UserCoupon wrongTemplate = unusedCoupon(951L, 1001L);
        wrongTemplate.setMerchantId(9L);
        wrongTemplate.setTemplateId(2002L);
        when(userCouponMapper.selectByIdAndUser(951L, 1001L)).thenReturn(wrongTemplate);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-EARLY", 951L, 9L))).getCode());

        CouponSettlement caseMismatch = settlement(9702L, 1001L, "ORD-CASE", 952L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ord-case", 952L)).thenReturn(caseMismatch);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(request(1001L, "ord-case", 952L, new BigDecimal("500.00")))).getCode());

        UserCoupon raceCoupon = unusedCoupon(953L, 1001L);
        raceCoupon.setMerchantId(9L);
        CouponSettlement raceTemplateMismatch = settlement(9703L, 1001L, "ORD-RACE-TPL", 953L, CouponEnums.SETTLEMENT_LOCKED);
        raceTemplateMismatch.setIssuerMerchantId(9L);
        raceTemplateMismatch.setTemplateId(2002L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-RACE-TPL", 953L)).thenReturn(null, raceTemplateMismatch);
        when(userCouponMapper.selectForLock(eq(953L), eq(1001L), any())).thenReturn(raceCoupon);
        when(idGenerator.nextId()).thenReturn(9703L);
        when(settlementMapper.insert(any(CouponSettlement.class))).thenThrow(new DuplicateKeyException("dup"));
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> service.lockCoupon(requestWithMerchant(1001L, "ORD-RACE-TPL", 953L, 9L))).getCode());

        assertEquals(6.0, counterValue("mall.coupon.lock.requests", "outcome", "conflict"));
    }

    @Test
    void combinedPrefetchReducesNormalAndReplayReadsAndFallsBackSafely() {
        CouponSettlementServiceImpl prefetched = new CouponSettlementServiceImpl(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, FIXED_CLOCK, prometheus, true);

        CouponLockPrefetch newLock = prefetchCouponOnly(1001L, 101L, 9L, false);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-NEW"), eq(101L), any())).thenReturn(newLock);
        when(idGenerator.nextId()).thenReturn(9801L);
        when(userCouponMapper.lockCoupon(eq(101L), eq(1001L), eq("ORD-PF-NEW"), any())).thenReturn(1);
        CouponLockResult locked = prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-NEW", 101L, 9L));
        assertEquals(new BigDecimal("50.00"), locked.getDiscountAmount());
        verify(settlementMapper, never()).selectByOrderAndCoupon(1001L, "ORD-PF-NEW", 101L);
        verify(userCouponMapper, never()).selectForLock(eq(101L), eq(1001L), any());
        verify(userCouponMapper, never()).selectByIdAndUser(101L, 1001L);

        CouponLockPrefetch replayRow = prefetchWithSettlement(
                1001L, 102L, 9L, 9802L, "ORD-PF-REP", 1002L, 9L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-REP"), eq(102L), any())).thenReturn(replayRow);
        CouponLockResult replayed = prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-REP", 102L, 9L));
        assertEquals(new BigDecimal("50.00"), replayed.getDiscountAmount());
        verify(settlementMapper, never()).selectByOrderAndCoupon(1001L, "ORD-PF-REP", 102L);
        verify(userCouponMapper, never()).selectForLock(eq(102L), eq(1001L), any());
        verify(userCouponMapper, never()).selectByIdAndUser(102L, 1001L);

        CouponLockPrefetch badOrder = prefetchWithSettlement(
                1001L, 103L, 9L, 9803L, "ORD-PF-CASE", 1002L, 9L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ord-pf-case"), eq(103L), any())).thenReturn(badOrder);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> prefetched.lockCoupon(requestWithMerchant(1001L, "ord-pf-case", 103L, 9L))).getCode());

        CouponLockPrefetch badTemplate = prefetchWithSettlement(
                1001L, 104L, 9L, 9804L, "ORD-PF-TPL", 2002L, 9L, CouponEnums.SETTLEMENT_LOCKED);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-TPL"), eq(104L), any())).thenReturn(badTemplate);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-TPL", 104L, 9L))).getCode());

        CouponLockPrefetch partialCoupon = prefetchWithSettlement(
                1001L, 105L, 9L, 9805L, "ORD-PF-PC", 1002L, 9L, CouponEnums.SETTLEMENT_LOCKED);
        partialCoupon.setCouponDeadlineReached(null);
        UserCoupon fullCoupon = unusedCoupon(105L, 1001L);
        fullCoupon.setMerchantId(9L);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-PC"), eq(105L), any())).thenReturn(partialCoupon);
        when(userCouponMapper.selectByIdAndUser(105L, 1001L)).thenReturn(fullCoupon);
        assertEquals(new BigDecimal("50.00"),
                prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-PC", 105L, 9L)).getDiscountAmount());
        verify(userCouponMapper).selectByIdAndUser(105L, 1001L);

        CouponLockPrefetch partialSettlement = prefetchCouponOnly(1001L, 106L, 9L, false);
        partialSettlement.setSettlementOrderId("ORD-PF-PS");
        CouponSettlement fullSettlement = settlement(9806L, 1001L, "ORD-PF-PS", 106L, CouponEnums.SETTLEMENT_LOCKED);
        fullSettlement.setIssuerMerchantId(9L);
        UserCoupon coupon106 = unusedCoupon(106L, 1001L);
        coupon106.setMerchantId(9L);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-PS"), eq(106L), any())).thenReturn(partialSettlement);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-PF-PS", 106L)).thenReturn(fullSettlement);
        when(userCouponMapper.selectByIdAndUser(106L, 1001L)).thenReturn(coupon106);
        assertEquals(new BigDecimal("50.00"),
                prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-PS", 106L, 9L)).getDiscountAmount());

        CouponSettlement dangling = settlement(9807L, 1001L, "ORD-PF-DANG", 107L, CouponEnums.SETTLEMENT_LOCKED);
        dangling.setIssuerMerchantId(9L);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-DANG"), eq(107L), any())).thenReturn(null);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-PF-DANG", 107L)).thenReturn(dangling);
        when(userCouponMapper.selectByIdAndUser(107L, 1001L)).thenReturn(null);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-DANG", 107L, 9L))).getCode());

        UserCoupon otherUserCoupon = unusedCoupon(108L, 2002L);
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-OTHER"), eq(108L), any())).thenReturn(null);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-PF-OTHER", 108L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(108L), eq(1001L), any())).thenReturn(null);
        when(userCouponMapper.selectById(108L)).thenReturn(otherUserCoupon);
        assertEquals(ResultCode.COUPON_NOT_OWNED.getCode(),
                assertThrows(BizException.class, () -> prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-OTHER", 108L, 9L))).getCode());

        RuntimeException sqlError = new RuntimeException("prefetch-sql-boom");
        when(settlementMapper.selectLockPrefetch(eq(1001L), eq("ORD-PF-ERR"), eq(109L), any())).thenThrow(sqlError);
        assertSame(sqlError, assertThrows(RuntimeException.class,
                () -> prefetched.lockCoupon(requestWithMerchant(1001L, "ORD-PF-ERR", 109L, 9L))));

        assertEquals(4.0, stageCounter("combined_prefetch", "hit"));
        assertEquals(4.0, stageCounter("combined_prefetch", "miss"));
        assertEquals(1.0, stageCounter("combined_prefetch", "error"));
        assertEquals(1.0, stageCounter("tx_insert", "ok"));
        assertEquals(1.0, stageCounter("tx_cas", "ok"));
        assertEquals(1.0, stageCounter("tx_non_sql", "ok"));
        assertOnlyAllowedLabels(prometheus.scrape());
    }

    @Test
    void combinedPrefetchMyBatisMappingAndNoMetricsDuringLockHoldWorkEndToEnd() {
        DriverManagerDataSource source = new DriverManagerDataSource(
                "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
                "sa", "");
        JdbcTemplate jdbc = new JdbcTemplate(source);
        jdbc.execute("""
                CREATE TABLE user_coupon (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, template_id BIGINT NOT NULL, merchant_id BIGINT,
                  coupon_name VARCHAR(128), type INT, discount_value DECIMAL(12,2), max_discount_amount DECIMAL(12,2),
                  threshold DECIMAL(12,2), target INT, product_code VARCHAR(64), status INT NOT NULL,
                  order_id VARCHAR(64), use_time DATETIME, expire_time DATETIME NOT NULL, create_time DATETIME, update_time DATETIME
                )
                """);
        jdbc.execute("""
                CREATE TABLE coupon_settlement (
                  id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, order_id VARCHAR(64) NOT NULL,
                  user_coupon_id BIGINT NOT NULL, template_id BIGINT NOT NULL,
                  issuer_merchant_id BIGINT, order_merchant_id BIGINT, status INT NOT NULL, refund_id VARCHAR(96),
                  order_amount DECIMAL(12,2), discount_amount DECIMAL(12,2), pay_amount DECIMAL(12,2),
                  lock_time DATETIME, settle_time DATETIME, create_time DATETIME, update_time DATETIME,
                  UNIQUE (order_id, user_coupon_id)
                )
                """);
        LocalDateTime created = LocalDateTime.of(2026, 1, 1, 10, 0);
        LocalDateTime future = LocalDateTime.of(2099, 1, 1, 0, 0);
        LocalDateTime past = LocalDateTime.of(2000, 1, 1, 0, 0);
        jdbc.update("""
                INSERT INTO user_coupon (
                  id, user_id, template_id, merchant_id, coupon_name, type, discount_value, max_discount_amount,
                  threshold, target, product_code, status, expire_time, create_time, update_time
                ) VALUES
                  (1, 7, 11, 9, 'SKU-COUPON', 2, 0.90, 20.00, 50.00, 1, 'SKU-1', 0, ?, ?, ?),
                  (2, 7, 11, 9, 'EXP-COUPON', 1, 10.00, NULL, 0.00, 0, NULL, 0, ?, ?, ?)
                """, future, created, created, past, created, created);
        jdbc.update("""
                INSERT INTO coupon_settlement (
                  id, user_id, order_id, user_coupon_id, template_id, issuer_merchant_id, order_merchant_id,
                  status, order_amount, discount_amount, pay_amount, lock_time, create_time, update_time
                ) VALUES (90, 7, 'ORD-DANG', 999, 11, 9, 9, 0, 100.00, 10.00, 90.00, ?, ?, ?)
                """, created, created, created);

        MybatisConfiguration configuration = new MybatisConfiguration(
                new Environment("prefetch", new SpringManagedTransactionFactory(), source));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(UserCouponMapper.class);
        configuration.addMapper(CouponSettlementMapper.class);
        SqlSessionTemplate session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(configuration));
        CouponSettlementMapper realSettlement = session.getMapper(CouponSettlementMapper.class);
        UserCouponMapper realWallet = session.getMapper(UserCouponMapper.class);

        CouponLockPrefetch rawBefore = realSettlement.selectLockPrefetch(7L, "ORD-MAP", 1L, LocalDateTime.now(FIXED_CLOCK));
        assertNotNull(rawBefore);
        assertTrue(rawBefore.matchesCoupon(7L, 1L));
        assertFalse(rawBefore.hasSettlement());
        assertEquals(11L, rawBefore.getCouponTemplateId());
        assertEquals(9L, rawBefore.getCouponMerchantId());
        assertEquals(new BigDecimal("20.00"), rawBefore.getCouponMaxDiscountAmount());
        assertEquals("SKU-1", rawBefore.getCouponProductCode());
        assertEquals(Boolean.FALSE, rawBefore.getCouponDeadlineReached());

        AtomicBoolean meterCalledWhileLocked = new AtomicBoolean(false);
        MeterRegistry lockGuardRegistry = new SimpleMeterRegistry() {
            @Override
            protected Timer newTimer(Meter.Id id, DistributionStatisticConfig config, PauseDetector pauseDetector) {
                return new NoopTimer(id) {
                    @Override
                    public void record(long amount, TimeUnit unit) {
                        if (TransactionSynchronizationManager.isActualTransactionActive()) {
                            meterCalledWhileLocked.set(true);
                        }
                    }
                };
            }

            @Override
            protected Counter newCounter(Meter.Id id) {
                return new Counter() {
                    @Override
                    public void increment(double amount) {
                        if (TransactionSynchronizationManager.isActualTransactionActive()) {
                            meterCalledWhileLocked.set(true);
                        }
                    }

                    @Override
                    public double count() {
                        return 0;
                    }

                    @Override
                    public Id getId() {
                        return id;
                    }
                };
            }
        };

        CouponSettlementMapper settlementSpy = mock(CouponSettlementMapper.class, delegatesTo(realSettlement));
        UserCouponMapper walletSpy = mock(UserCouponMapper.class, delegatesTo(realWallet));

        TransactionTemplate txTemplate = new TransactionTemplate(new DataSourceTransactionManager(source));
        IdGenerator ids = mock(IdGenerator.class);
        when(ids.nextId()).thenReturn(700L);
        CouponSettlementServiceImpl dbService = new CouponSettlementServiceImpl(
                settlementSpy, walletSpy, ids, txTemplate, mock(OrderFeignClient.class),
                userCouponCacheService, FIXED_CLOCK, lockGuardRegistry, true);

        CouponLockRequest req = requestWithMerchant(7L, "ORD-MAP", 1L, 9L);
        req.setOrderAmount(new BigDecimal("100.00"));
        req.setProductCode("SKU-1");
        CouponLockResult locked = dbService.lockCoupon(req);
        assertEquals(new BigDecimal("10.00"), locked.getDiscountAmount());
        assertEquals(new BigDecimal("90.00"), locked.getPayAmount());
        assertFalse(meterCalledWhileLocked.get());

        CouponLockPrefetch rawAfter = realSettlement.selectLockPrefetch(7L, "ORD-MAP", 1L, LocalDateTime.now(FIXED_CLOCK));
        assertNotNull(rawAfter);
        assertTrue(rawAfter.hasCompleteSettlement());
        assertTrue(rawAfter.matchesCoupon(7L, 1L));
        assertEquals(700L, rawAfter.getSettlementId());
        assertEquals(7L, rawAfter.getSettlementUserId());
        assertEquals("ORD-MAP", rawAfter.getSettlementOrderId());
        assertEquals(1L, rawAfter.getSettlementUserCouponId());
        assertEquals(11L, rawAfter.getSettlementTemplateId());
        assertEquals(9L, rawAfter.getSettlementIssuerMerchantId());
        assertEquals(CouponEnums.SETTLEMENT_LOCKED, rawAfter.getSettlementStatus());
        assertEquals(new BigDecimal("10.00"), rawAfter.getSettlementDiscountAmount());
        assertEquals(new BigDecimal("90.00"), rawAfter.getSettlementPayAmount());

        assertEquals(locked, dbService.lockCoupon(req));
        verify(settlementSpy, never()).selectByOrderAndCoupon(7L, "ORD-MAP", 1L);
        verify(walletSpy, never()).selectForLock(eq(1L), eq(7L), any());
        verify(walletSpy, never()).selectByIdAndUser(1L, 7L);

        CouponLockRequest expiredReq = requestWithMerchant(7L, "ORD-EXP-MAP", 2L, 9L);
        assertEquals(ResultCode.COUPON_EXPIRED.getCode(),
                assertThrows(BizException.class, () -> dbService.lockCoupon(expiredReq)).getCode());
        assertEquals(CouponEnums.COUPON_EXPIRED,
                jdbc.queryForObject("SELECT status FROM user_coupon WHERE id = 2 AND user_id = 7", Integer.class));

        CouponLockRequest danglingReq = requestWithMerchant(7L, "ORD-DANG", 999L, 9L);
        assertEquals(ResultCode.COUPON_SETTLEMENT_CONFLICT.getCode(),
                assertThrows(BizException.class, () -> dbService.lockCoupon(danglingReq)).getCode());
    }

    @Test
    void springCombinedPrefetchConstructorDefaultsToFalseAndHonorsTrue() throws Exception {
        Constructor<CouponSettlementServiceImpl> ctor = CouponSettlementServiceImpl.class.getConstructor(
                CouponSettlementMapper.class,
                UserCouponMapper.class,
                IdGenerator.class,
                TransactionTemplate.class,
                OrderFeignClient.class,
                UserCouponCacheService.class,
                ObjectProvider.class,
                ObjectProvider.class,
                boolean.class);
        Value value = ctor.getParameters()[8].getAnnotation(Value.class);
        assertNotNull(value);
        assertEquals("${mall.coupon.lock.combined-prefetch:false}", value.value());

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(prometheus);
        CouponSettlementServiceImpl disabled = ctor.newInstance(
                settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                orderFeignClient, userCouponCacheService, null, provider, false);
        UserCoupon coupon = unusedCoupon(921L, 1001L);
        when(settlementMapper.selectByOrderAndCoupon(1001L, "ORD-CFG-OFF", 921L)).thenReturn(null);
        when(userCouponMapper.selectForLock(eq(921L), eq(1001L), any())).thenReturn(coupon);
        when(idGenerator.nextId()).thenReturn(9210L);
        when(userCouponMapper.lockCoupon(eq(921L), eq(1001L), eq("ORD-CFG-OFF"), any())).thenReturn(1);
        assertEquals(new BigDecimal("50.00"),
                disabled.lockCoupon(request(1001L, "ORD-CFG-OFF", 921L, new BigDecimal("500.00"))).getDiscountAmount());
        verify(settlementMapper, never()).selectLockPrefetch(any(), any(), any(), any());
        assertEquals(0.0, gaugeValue(prometheus, "mall.coupon.lock.combined_prefetch"));

        PrometheusMeterRegistry enabledRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            @SuppressWarnings("unchecked")
            ObjectProvider<MeterRegistry> enabledProvider = mock(ObjectProvider.class);
            when(enabledProvider.getIfAvailable()).thenReturn(enabledRegistry);
            CouponSettlementServiceImpl enabled = ctor.newInstance(
                    settlementMapper, userCouponMapper, idGenerator, transactionTemplate,
                    orderFeignClient, userCouponCacheService, null, enabledProvider, true);
            assertNotNull(enabled);
            assertEquals(1.0, gaugeValue(enabledRegistry, "mall.coupon.lock.combined_prefetch"));
            assertTrue(enabledRegistry.scrape().contains("mall_coupon_lock_combined_prefetch 1.0"));
        } finally {
            enabledRegistry.close();
        }
    }

    private double gaugeValue(PrometheusMeterRegistry registry, String name) {
        Gauge gauge = registry.find(name).gauge();
        assertNotNull(gauge);
        return gauge.value();
    }

    private double counterValue(String name, String key, String value) {
        Counter counter = prometheus.find(name).tag(key, value).counter();
        return counter == null ? 0.0 : counter.count();
    }

    private double stageCounter(String stage, String result) {
        Counter counter = prometheus.find("mall.coupon.lock.stage.calls").tag("stage", stage).tag("result", result).counter();
        return counter == null ? 0.0 : counter.count();
    }

    private long timerCount(String name, String key, String value) {
        Timer timer = prometheus.find(name).tag(key, value).timer();
        return timer == null ? 0L : timer.count();
    }

    private void assertScrapedMetric(String scraped, String metricName, String... expectedLabels) {
        for (String line : scraped.split("\\R")) {
            if (!line.startsWith(metricName + "{")) {
                continue;
            }
            boolean allMatched = true;
            for (String expected : expectedLabels) {
                if (!line.contains(expected)) {
                    allMatched = false;
                    break;
                }
            }
            if (allMatched) {
                return;
            }
        }
        fail(() -> "Missing metric " + metricName + " with labels " + Set.of(expectedLabels) + " in:\n" + scraped);
    }

    private void assertOnlyAllowedLabels(String scraped) {
        for (String line : scraped.split("\\R")) {
            if (!line.startsWith("mall_coupon_lock_")) {
                continue;
            }
            int open = line.indexOf('{');
            int close = line.indexOf('}');
            if (open < 0 || close <= open) {
                continue;
            }
            Matcher matcher = LABEL_KEY_PATTERN.matcher(line.substring(open + 1, close));
            while (matcher.find()) {
                assertTrue(ALLOWED_LABELS.contains(matcher.group(1)), () -> "Unexpected label in line: " + line);
            }
        }
    }

    private void stubRaceMismatch(
            long couponId,
            long userId,
            String orderId,
            long requestMerchant,
            CouponSettlement concurrent,
            Long couponMerchant) {
        UserCoupon coupon = unusedCoupon(couponId, userId);
        coupon.setMerchantId(couponMerchant);
        if (concurrent.getIssuerMerchantId() == null) {
            concurrent.setIssuerMerchantId(requestMerchant);
        }
        when(settlementMapper.selectByOrderAndCoupon(userId, orderId, couponId)).thenReturn(null, concurrent);
        when(userCouponMapper.selectForLock(eq(couponId), eq(userId), any())).thenReturn(coupon);
    }

    private CouponLockRequest requestWithMerchant(long userId, String orderId, long couponId, long merchantId) {
        CouponLockRequest req = request(userId, orderId, couponId, new BigDecimal("500.00"));
        req.setMerchantId(merchantId);
        return req;
    }

    private CouponLockRequest request(long userId, String orderId, long couponId, BigDecimal amount) {
        CouponLockRequest req = new CouponLockRequest();
        req.setUserId(userId);
        req.setOrderId(orderId);
        req.setUserCouponId(couponId);
        req.setOrderAmount(amount);
        return req;
    }

    private CouponSettlement settlement(long id, long userId, String orderId, long couponId, int status) {
        CouponSettlement row = new CouponSettlement();
        row.setId(id);
        row.setUserId(userId);
        row.setOrderId(orderId);
        row.setUserCouponId(couponId);
        row.setTemplateId(1002L);
        row.setStatus(status);
        row.setDiscountAmount(new BigDecimal("50.00"));
        row.setPayAmount(new BigDecimal("450.00"));
        return row;
    }

    private CouponLockPrefetch prefetchCouponOnly(long userId, long couponId, Long merchantId, boolean deadlineReached) {
        CouponLockPrefetch row = new CouponLockPrefetch();
        row.setCouponId(couponId);
        row.setCouponUserId(userId);
        row.setCouponTemplateId(1002L);
        row.setCouponMerchantId(merchantId);
        row.setCouponType(CouponEnums.TYPE_DISCOUNT);
        row.setCouponDiscountValue(new BigDecimal("0.90"));
        row.setCouponMaxDiscountAmount(new BigDecimal("200.00"));
        row.setCouponThreshold(BigDecimal.ZERO);
        row.setCouponTarget(CouponEnums.TARGET_ALL);
        row.setCouponStatus(CouponEnums.COUPON_UNUSED);
        row.setCouponDeadlineReached(deadlineReached);
        return row;
    }

    private CouponLockPrefetch prefetchWithSettlement(
            long userId,
            long couponId,
            Long couponMerchantId,
            long settlementId,
            String orderId,
            long settlementTemplateId,
            Long issuerMerchantId,
            int status) {
        CouponLockPrefetch row = prefetchCouponOnly(userId, couponId, couponMerchantId, false);
        row.setSettlementId(settlementId);
        row.setSettlementUserId(userId);
        row.setSettlementOrderId(orderId);
        row.setSettlementUserCouponId(couponId);
        row.setSettlementTemplateId(settlementTemplateId);
        row.setSettlementIssuerMerchantId(issuerMerchantId);
        row.setSettlementStatus(status);
        row.setSettlementDiscountAmount(new BigDecimal("50.00"));
        row.setSettlementPayAmount(new BigDecimal("450.00"));
        return row;
    }

    private UserCoupon unusedCoupon(long id, long userId) {
        UserCoupon coupon = new UserCoupon();
        coupon.setId(id);
        coupon.setUserId(userId);
        coupon.setTemplateId(1002L);
        coupon.setType(CouponEnums.TYPE_DISCOUNT);
        coupon.setDiscountValue(new BigDecimal("0.90"));
        coupon.setMaxDiscountAmount(new BigDecimal("200.00"));
        coupon.setThreshold(BigDecimal.ZERO);
        coupon.setTarget(CouponEnums.TARGET_ALL);
        coupon.setStatus(CouponEnums.COUPON_UNUSED);
        coupon.setExpireTime(LocalDateTime.now(FIXED_CLOCK).plusDays(1));
        return coupon;
    }
}
