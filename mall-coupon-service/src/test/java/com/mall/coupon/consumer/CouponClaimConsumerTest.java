package com.mall.coupon.consumer;

import com.mall.common.constants.RedisKey;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.service.impl.CouponIssueDelivery;
import com.mall.coupon.service.impl.CouponIssueHolds;
import com.mall.coupon.service.impl.CouponIssueLedger;
import com.mall.coupon.service.impl.CouponIssueMetrics;
import com.mall.coupon.service.impl.CouponIssueSnapshot;
import com.mall.coupon.service.impl.CouponIssueShardExecutor;
import com.mall.coupon.service.impl.CouponIssueTransactions;
import com.mall.coupon.service.impl.CouponIssueWallet;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.util.Map;
import java.util.ArrayList;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponClaimConsumerTest {
    private final CouponIssueShardExecutor executor = new CouponIssueShardExecutor(2);

    @org.junit.jupiter.api.AfterEach
    void close() {
        executor.close();
    }

    @Test
    void minimumFetchBytesIsScopedToIssuedCouponsWithAnIndependentWaitDeadline() throws Exception {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try {
            var consumer = new CouponClaimConsumer(mock(), mock(), mock(), mock());
            assertThrows(IllegalArgumentException.class, () -> consumer.configureIssueFetchMinimum(-1, registry));
            assertThrows(IllegalArgumentException.class, () -> consumer.configureIssueFetchMinimum(1048577, registry));
            consumer.configureIssueFetchMinimum(0, registry);
            assertArrayEquals(new String[0], consumer.issueFetchProperties());
            consumer.configureIssueFetchMinimum(32768, registry);
            assertEquals(32768.0, registry.get("mall.coupon.issue.fetch.override.bytes").gauge().value());
            assertArrayEquals(new String[]{"fetch.min.bytes=32768"}, consumer.issueFetchProperties());
            consumer.configureIssueFetch(75, registry);
            consumer.configureIssueHeartbeat(250, registry);
            assertArrayEquals(new String[]{"fetch.max.wait.ms=75", "fetch.min.bytes=32768", "heartbeat.interval.ms=250"},
                    consumer.issueFetchProperties());
            var listener = org.springframework.kafka.annotation.KafkaListener.class;
            assertArrayEquals(new String[]{"#{__listener.issueFetchProperties()}"},
                    CouponClaimConsumer.class.getMethod("onIssue", List.class).getAnnotation(listener).properties());
            assertArrayEquals(new String[0],
                    CouponClaimConsumer.class.getMethod("onMessage", List.class).getAnnotation(listener).properties());
        } finally {
            registry.close();
        }
    }

    @Test
    void onlyIssuedCouponsCanOverrideFetchWaitAndFailuresPropagateToKafka() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        try {
            var delivery = mock(CouponIssueDelivery.class);
            var consumer = new CouponClaimConsumer(mock(), mock(), mock(), delivery);
            consumer.configureIssueFetch(0, registry);
            assertArrayEquals(new String[0], consumer.issueFetchProperties());
            assertThrows(IllegalArgumentException.class, () -> consumer.configureIssueFetch(-1, registry));
            assertThrows(IllegalArgumentException.class, () -> consumer.configureIssueFetch(251, registry));
            consumer.configureIssueFetch(75, registry);
            assertArrayEquals(new String[]{"fetch.max.wait.ms=75"}, consumer.issueFetchProperties());
            assertEquals(75.0, registry.get("mall.coupon.issue.fetch.override.ms").gauge().value());
            assertThrows(IllegalArgumentException.class, () -> consumer.configureIssueHeartbeat(-1, registry));
            consumer.configureIssueHeartbeat(250, registry);
            assertArrayEquals(new String[]{"fetch.max.wait.ms=75", "heartbeat.interval.ms=250"}, consumer.issueFetchProperties());
            assertEquals(250.0, registry.get("mall.coupon.issue.heartbeat.override.ms").gauge().value());
            consumer.configureIssueFetch(0, registry);
            assertArrayEquals(new String[]{"heartbeat.interval.ms=250"}, consumer.issueFetchProperties());
            consumer.configureIssueHeartbeat(0, registry);
            assertArrayEquals(new String[0], consumer.issueFetchProperties());
            var batch = List.of(sampleMsg(1, 11, 1), sampleMsg(2, 12, 1));
            org.mockito.Mockito.doThrow(new IllegalStateException("wallet")).doNothing().when(delivery).consume(batch, true);
            assertThrows(IllegalStateException.class, () -> consumer.onIssue(batch));
            consumer.onIssue(batch);
            consumer.onIssue(List.of());
            consumer.onIssue(null);
            verify(delivery, org.mockito.Mockito.times(2)).consume(batch, true);
            var summary = registry.get("mall.coupon.issue.fetch.records").summary();
            assertEquals(2, summary.count());
            assertEquals(4.0, summary.totalAmount());
        } finally {
            registry.close();
        }
    }

    @Test
    void trackedClaimsRecoverOnceAndReleasedCopiesCannotEnterLegacyCompensation() {
        UserCouponMapper coupons = mock(UserCouponMapper.class);
        CouponTemplateMapper templates = mock(CouponTemplateMapper.class);
        LuaScriptExecutor scripts = mock(LuaScriptExecutor.class);
        UserCouponCacheService cache = mock(UserCouponCacheService.class);
        CouponClaimReservations reservations = mock(CouponClaimReservations.class);
        CouponClaimMessage pending = sampleMsg(99, 10, 1);
        pending.setReservationTracked(true);
        CouponClaimMessage released = sampleMsg(100, 10, 1);
        released.setReservationTracked(true);
        when(reservations.claimBatch(List.of(pending, released))).thenReturn(List.of(pending));
        CouponClaimConsumer consumer = consumer(coupons, templates, scripts,
                mock(StringRedisTemplate.class), cache, reservations, pending);
        consumer.onMessage(List.of(pending, released));
        verify(reservations).claimBatch(List.of(pending, released));
        verify(reservations).complete(pending);
        verify(reservations, never()).complete(released);
        verify(templates, never()).incrReceivedBy(any(), org.mockito.ArgumentMatchers.anyInt());
        org.mockito.Mockito.verifyNoInteractions(scripts);
    }

    @Test
    @SuppressWarnings("unchecked")
    void onMessage_shouldSkipRolledBackTokensPersistValidAndEvictCache() {
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        UserCouponCacheService cacheService = mock(UserCouponCacheService.class);

        CouponClaimMessage valid = sampleMsg(1L, 100L, 1001L);
        CouponClaimMessage rolledBack = sampleMsg(2L, 100L, 1002L);

        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),
                eq(List.of(RedisKey.couponClaimToken(100L, 1L))), eq("1"), any()))
                .thenReturn(List.of(1L, 0L));
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),
                eq(List.of(RedisKey.couponClaimToken(100L, 2L))), eq("2"), any()))
                .thenReturn(List.of(0L, 0L));
        when(luaExecutor.parse(List.of(1L, 0L))).thenReturn(new long[]{1L, 0L});
        when(luaExecutor.parse(List.of(0L, 0L))).thenReturn(new long[]{0L, 0L});
        when(templateMapper.incrReceivedBy(100L, 1)).thenReturn(1);

        CouponClaimConsumer consumer = consumer(
                userCouponMapper, templateMapper, luaExecutor, redis, cacheService, mock(CouponClaimReservations.class), null);
        consumer.onMessage(List.of(valid, rolledBack));

        verify(userCouponMapper).batchInsertIgnore(argThat(list -> list.size() == 1
                && list.get(0).getId().equals(1L)
                && new BigDecimal("50.00").compareTo(list.get(0).getMaxDiscountAmount()) == 0
                && Integer.valueOf(1).equals(list.get(0).getTarget())
                && "SKU-1".equals(list.get(0).getProductCode())));
        verify(templateMapper).incrReceivedBy(100L, 1);
        verify(cacheService).evictIssuedWallet(1001L);
    }

    @Test
    void onMessage_whenLegacyTokenExpiredAndNotInDb_shouldLeaveStockForReconciliation() {
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        UserCouponCacheService cacheService = mock(UserCouponCacheService.class);

        CouponClaimMessage expiredMsg = sampleMsg(99L, 100L, 1001L);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),
                eq(List.of(RedisKey.couponClaimToken(100L, 99L))), eq("99"), any()))
                .thenReturn(List.of(0L, 0L));
        when(luaExecutor.parse(List.of(0L, 0L))).thenReturn(new long[]{0L, 0L});
        when(userCouponMapper.selectById(99L)).thenReturn(null);

        CouponClaimConsumer consumer = consumer(
                userCouponMapper, templateMapper, luaExecutor, redis, cacheService, mock(CouponClaimReservations.class), null);
        consumer.onMessage(List.of(expiredMsg));

        verify(userCouponMapper).selectById(99L);
        verify(luaExecutor, never()).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE), anyList(), any(), any());
        verify(userCouponMapper, never()).batchInsertIgnore(any());
        org.mockito.Mockito.verifyNoInteractions(templateMapper, redis);
    }

    @Test
    @SuppressWarnings("unchecked")
    void onMessage_whenTokenMissingButAlreadyPersistedInDb_shouldNotCompensateStock() {
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        UserCouponCacheService cacheService = mock(UserCouponCacheService.class);

        CouponClaimMessage redelivered = sampleMsg(88L, 100L, 1001L);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),
                eq(List.of(RedisKey.couponClaimToken(100L, 88L))), eq("88"), any()))
                .thenReturn(List.of(0L, 0L));
        when(luaExecutor.parse(List.of(0L, 0L))).thenReturn(new long[]{0L, 0L});
        UserCoupon existing = new UserCoupon();
        existing.setId(88L);
        when(userCouponMapper.selectById(88L)).thenReturn(existing);

        CouponClaimConsumer consumer = consumer(
                userCouponMapper, templateMapper, luaExecutor, redis, cacheService, mock(CouponClaimReservations.class), null);
        consumer.onMessage(List.of(redelivered));

        verify(luaExecutor, never()).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_EXPIRE_COMPENSATE),
                anyList(), any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void onMessage_shouldThrowAndRollbackWhenIncrReceivedReturnsZero() {
        UserCouponMapper userCouponMapper = mock(UserCouponMapper.class);
        CouponTemplateMapper templateMapper = mock(CouponTemplateMapper.class);
        LuaScriptExecutor luaExecutor = mock(LuaScriptExecutor.class);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        UserCouponCacheService cacheService = mock(UserCouponCacheService.class);

        CouponClaimMessage valid = sampleMsg(10L, 100L, 1001L);
        when(luaExecutor.execute(eq(LuaScriptExecutor.SCRIPT_TOKEN_CLAIM),
                eq(List.of(RedisKey.couponClaimToken(100L, 10L))), eq("10"), any()))
                .thenReturn(List.of(1L, 0L));
        when(luaExecutor.parse(List.of(1L, 0L))).thenReturn(new long[]{1L, 0L});
        when(templateMapper.incrReceivedBy(100L, 1)).thenReturn(0);

        CouponClaimConsumer consumer = consumer(
                userCouponMapper, templateMapper, luaExecutor, redis, cacheService, mock(CouponClaimReservations.class), null);
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> consumer.onMessage(List.of(valid)));
    }

    private CouponClaimConsumer consumer(UserCouponMapper coupons, CouponTemplateMapper templates,
            LuaScriptExecutor lua, StringRedisTemplate redis, UserCouponCacheService cache,
            CouponClaimReservations reservations, CouponClaimMessage existing) {
        var manager = mock(PlatformTransactionManager.class);
        when(manager.getTransaction(any())).thenAnswer(call -> new SimpleTransactionStatus());
        var tx = new CouponIssueTransactions(manager);
        var metrics = mock(CouponIssueMetrics.class);
        var rows = mock(CouponIssueMapper.class);
        var snapshot = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());
        var holds = mock(CouponIssueHolds.class);
        var wallet = new CouponIssueWallet(coupons, tx, mock(DataSource.class));
        var ledger = new CouponIssueLedger(templates, rows, wallet, holds, snapshot, tx, mock(), metrics, reservations);
        var delivered = new ArrayList<UserCoupon>();
        when(coupons.batchInsertIgnore(any())).thenAnswer(call -> {
            var batch = call.<List<UserCoupon>>getArgument(0);
            delivered.addAll(batch);
            return batch.size();
        });
        when(coupons.issuedCoupons(anyList(), anyList())).thenAnswer(call -> List.copyOf(delivered));
        when(rows.insert(anyList())).thenAnswer(call -> call.<List<?>>getArgument(0).size());
        when(rows.confirm(org.mockito.ArgumentMatchers.anyLong(), anyList())).thenReturn(1);
        when(templates.lockForConfirmation(org.mockito.ArgumentMatchers.anyLong())).thenAnswer(call -> call.getArgument(0));
        when(templates.findForPublish(org.mockito.ArgumentMatchers.anyLong())).thenAnswer(call -> {
            var template = new CouponTemplate();
            template.setId(call.getArgument(0));
            template.setPerUserLimit(3);
            template.setTotal(10);
            template.setReceived(0);
            return template;
        });
        if (existing != null) {
            when(reservations.snapshots(10L, List.of(existing.getId()))).thenReturn(Map.of(existing.getId(), existing));
            try {
                String payload = new ObjectMapper().findAndRegisterModules().writeValueAsString(existing);
                when(rows.entries(List.of(existing.getId()))).thenReturn(List.of(
                        new CouponIssue(existing.getId(), existing.getTemplateId(), existing.getUserId(), null,
                                null, 1, payload, "origin", 0, true)));
            } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
                throw new AssertionError(failure);
            }
        }
        var delivery = new CouponIssueDelivery(ledger, wallet, snapshot, holds, reservations, cache, redis, rows, metrics, executor);
        return new CouponClaimConsumer(coupons, lua, reservations, delivery);
    }

    private CouponClaimMessage sampleMsg(long id, long templateId, long userId) {
        CouponClaimMessage m = new CouponClaimMessage();
        m.setId(id);
        m.setTemplateId(templateId);
        m.setUserId(userId);
        m.setCouponName("券");
        m.setType(1);
        m.setDiscountValue(BigDecimal.TEN);
        m.setMaxDiscountAmount(new BigDecimal("50.00"));
        m.setThreshold(BigDecimal.ZERO);
        m.setTarget(1);
        m.setProductCode("SKU-1");
        m.setStatus(0);
        m.setExpireTime(LocalDateTime.now().plusDays(1));
        m.setCreateTime(LocalDateTime.now());
        m.setUpdateTime(LocalDateTime.now());
        return m;
    }
}
