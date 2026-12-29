package com.mall.coupon.service.impl;

import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.CouponSettlementMapper.SettlementKey;
import com.mall.coupon.mapper.UserCouponMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class GroupedCouponLocksTest {
    private static final String FLAG = "mall.coupon.lock.grouped-write";
    private static final String METRIC = "mall.coupon.lock.grouped.";
    private static final LocalDateTime NOW = LocalDateTime.of(2030, 1, 1, 0, 0);
    private final HikariDataSource source = mock();
    private final Connection connection = mock();
    private final ObjectProvider<SqlSessionFactory> sessions = mock();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CouponSettlementMapper mapper = mock();
    private final UserCouponCacheService cache = mock();
    private final IdGenerator ids = mock();
    private final Clock clock = mock();
    private final TransactionTemplate transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
    private final CouponLockRequest a = request(5, "order-A", 51);
    private final CouponLockRequest b = request(8, "order-B", 52);
    private final CouponLockBatchRequest batch = new CouponLockBatchRequest(List.of(b, a));
    private final List<SettlementKey> keys = List.of(new SettlementKey(8, "order-B", 52), new SettlementKey(5, "order-A", 51));
    private final UserCoupon first = coupon(51, 5);
    private final UserCoupon second = coupon(52, 8);
    private GroupedCouponLocks locks;

    @BeforeEach
    void setup() throws Exception {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:3306/mall_coupon");
        when(source.getDriverClassName()).thenReturn("com.mysql.cj.jdbc.Driver");
        when(source.getConnection()).thenReturn(connection);
        when(connection.getAutoCommit()).thenReturn(true);
        SqlSessionFactory factory = mock();
        Configuration configuration = mock();
        when(sessions.getIfUnique()).thenReturn(factory);
        when(factory.getConfiguration()).thenReturn(configuration);
        when(configuration.hasMapper(CouponSettlementMapper.class)).thenReturn(true);
        when(configuration.hasMapper(UserCouponMapper.class)).thenReturn(true);
        when(configuration.getEnvironment()).thenReturn(
                new org.apache.ibatis.mapping.Environment("group", new SpringManagedTransactionFactory(), source));
        var sequence = new AtomicLong(1000L);
        when(ids.nextId()).thenAnswer(call -> sequence.incrementAndGet());
        when(clock.getZone()).thenReturn(ZoneOffset.UTC);
        when(clock.instant()).thenReturn(NOW.toInstant(ZoneOffset.UTC));
        when(mapper.readGroupWallets(keys)).thenReturn(List.of(first, second));
        when(mapper.insertGroupLocks(anyList())).thenReturn(2);
        when(mapper.lockGroupWallets(keys)).thenReturn(List.of(coupon(51, 5), coupon(52, 8)));
        when(mapper.markGroupLocked(eq(keys), any())).thenReturn(2);
        locks = configure(new MockEnvironment().withProperty(FLAG, "true"));
    }

    @AfterEach
    void close() {
        meters.close();
    }

    private GroupedCouponLocks configure(MockEnvironment environment) {
        meters.clear();
        return new GroupedCouponLocks(source, transactions, sessions, environment, meters, mapper, ids, clock, cache);
    }

    private static CouponLockRequest request(long buyer, String order, long coupon) {
        var item = new CouponLockRequest();
        item.setUserId(buyer);
        item.setOrderId(order);
        item.setUserCouponId(coupon);
        item.setMerchantId(9L);
        item.setOrderAmount(new BigDecimal("110.01"));
        item.setProductCode("SKU");
        return item;
    }

    private static UserCoupon coupon(long id, long buyer) {
        var row = new UserCoupon();
        row.setId(id);
        row.setUserId(buyer);
        row.setMerchantId(9L);
        row.setTemplateId(123L);
        row.setType(CouponEnums.TYPE_DISCOUNT);
        row.setDiscountValue(new BigDecimal("0.75"));
        row.setThreshold(new BigDecimal("50.00"));
        row.setMaxDiscountAmount(new BigDecimal("25.00"));
        row.setTarget(CouponEnums.TARGET_PRODUCT);
        row.setProductCode("SKU");
        row.setStatus(CouponEnums.COUPON_UNUSED);
        row.setExpireTime(NOW.plusDays(1));
        return row;
    }

    private double count(String name) {
        return meters.get(METRIC + name).counter().count();
    }

    private static void retry(CouponLockBatchResult result) {
        assertEquals(CouponLockBatchResult.Status.RETRY_INDIVIDUALLY, result.status());
        assertTrue(result.entries().isEmpty());
    }

    @Test
    void optInNeedsOneVerifiedDatabaseAndAnIndependentTransaction() throws Exception {
        retry(configure(new MockEnvironment()).lock(batch));
        assertEquals(0, meters.get(METRIC + "enabled").gauge().value());
        var routed = new MockEnvironment().withProperty(FLAG, "true");
        routed.setActiveProfiles("sharding");
        retry(configure(routed).lock(batch));
        when(sessions.getIfUnique()).thenReturn(null);
        retry(configure(new MockEnvironment().withProperty(FLAG, "true")).lock(batch));
        verify(source, never()).getConnection();
        transactions.executeWithoutResult(status -> retry(locks.lock(batch)));
        verifyNoInteractions(mapper, cache);
    }

    @Test
    void refusesAmbiguousIdentitiesAndNonCurrencyInputsBeforeAnyRead() throws Exception {
        retry(locks.lock(new CouponLockBatchRequest(List.of(a))));
        retry(locks.lock(new CouponLockBatchRequest(Collections.nCopies(17, a))));
        for (var item : List.of(request(5, "other", 60), request(6, "ORDER-A", 60), request(6, "other", 51),
                request(6, " other ", 60), request(0, "other", 60), request(6, "other", -1))) {
            retry(locks.lock(new CouponLockBatchRequest(List.of(a, item))));
        }
        for (var amount : List.of("-0.01", "0", "1.001", "10000000000.00")) {
            b.setOrderAmount(new BigDecimal(amount));
            retry(locks.lock(batch));
        }
        verify(source, never()).getConnection();
        verifyNoInteractions(mapper, cache);
        assertEquals(12, count("fallbacks"));
    }

    @Test
    void locksInOneTransactionAndReturnsTheOriginalOrderAndVerifiedPricesAfterCommit() throws Exception {
        b.setMerchantId(null);
        b.setOrderAmount(new BigDecimal("10.00"));
        second.setMerchantId(null);
        second.setType(CouponEnums.TYPE_FIXED);
        second.setThreshold(BigDecimal.ZERO);
        second.setDiscountValue(new BigDecimal("12.00"));
        when(mapper.lockGroupWallets(keys)).thenReturn(List.of(first, second));
        var result = locks.lock(batch);
        assertEquals(CouponLockBatchResult.Status.LOCKED, result.status());
        assertEquals(2, result.entries().size());
        assertEquals(new CouponLockBatchResult.Entry(8, "order-B", 52, result.entries().get(0).result()), result.entries().get(0));
        assertEquals(new BigDecimal("0.00"), result.entries().get(0).result().getPayAmount());
        var priced = result.entries().get(1);
        assertEquals(5, priced.userId());
        assertEquals("order-A", priced.orderId());
        assertEquals(51, priced.userCouponId());
        assertEquals(51L, priced.result().getUserCouponId());
        assertEquals(9L, priced.result().getMerchantId());
        assertEquals("SKU", priced.result().getProductCode());
        assertEquals(new BigDecimal("25.00"), priced.result().getDiscountAmount());
        assertEquals(new BigDecimal("85.01"), priced.result().getPayAmount());
        var order = inOrder(mapper, connection, cache);
        order.verify(mapper).readGroupWallets(keys);
        order.verify(mapper).insertGroupLocks(org.mockito.ArgumentMatchers.argThat(rows ->
                rows.size() == 2 && rows.get(0).getOrderId().equals("order-A") && rows.get(1).getOrderId().equals("order-B")
                        && rows.stream().allMatch(row -> row.getStatus() == CouponEnums.SETTLEMENT_LOCKED
                        && row.getPayAmount().add(row.getDiscountAmount()).equals(row.getOrderAmount()))));
        order.verify(mapper).lockGroupWallets(keys);
        order.verify(mapper).markGroupLocked(keys, NOW);
        order.verify(connection).commit();
        order.verify(cache).evictUnusedCouponsBatch(List.of(8L, 5L));
        assertEquals(1, count("batches"));
        assertEquals(2, count("rows"));
        assertEquals(0, count("fallbacks"));
        assertEquals(1, meters.get(METRIC + "duration").timer().count());
    }

    @Test
    void oneInvalidWalletOrPricingRuleRejectsTheEntireGroupBeforeInsert() throws Exception {
        a.setOrderAmount(new BigDecimal("49.99"));
        retry(locks.lock(batch));
        a.setOrderAmount(new BigDecimal("100.00"));
        a.setProductCode("sku");
        retry(locks.lock(batch));
        a.setProductCode("SKU");
        a.setMerchantId(99L);
        retry(locks.lock(batch));
        a.setMerchantId(9L);
        first.setUserId(8L);
        retry(locks.lock(batch));
        first.setUserId(5L);
        first.setStatus(CouponEnums.COUPON_LOCKED);
        retry(locks.lock(batch));
        first.setStatus(CouponEnums.COUPON_UNUSED);
        first.setExpireTime(NOW);
        retry(locks.lock(batch));
        when(mapper.readGroupWallets(keys)).thenReturn(List.of(second));
        retry(locks.lock(batch));
        verify(mapper, never()).insertGroupLocks(anyList());
        verify(connection, times(7)).rollback();
        verifyNoInteractions(cache);
        assertEquals(7, count("fallbacks"));
    }

    @Test
    void duplicateInsertShortWritesAndChangedLockedSnapshotRollBackEverySettlement() throws Exception {
        when(mapper.insertGroupLocks(anyList())).thenThrow(new DuplicateKeyException("raced")).thenReturn(1, 2);
        retry(locks.lock(batch));
        retry(locks.lock(batch));
        var changed = coupon(51, 5);
        changed.setDiscountValue(new BigDecimal("0.90"));
        when(mapper.lockGroupWallets(keys)).thenReturn(List.of(changed, second));
        retry(locks.lock(batch));
        verify(mapper, never()).markGroupLocked(anyList(), any());
        var afterLock = NOW.plusDays(1);
        when(mapper.lockGroupWallets(keys)).thenAnswer(call -> {
            when(clock.instant()).thenReturn(afterLock.toInstant(ZoneOffset.UTC));
            return List.of(first, second);
        });
        when(mapper.markGroupLocked(keys, afterLock)).thenReturn(1);
        retry(locks.lock(batch));
        verify(mapper).markGroupLocked(keys, afterLock);
        verify(connection, times(4)).rollback();
        verify(connection, never()).commit();
        verifyNoInteractions(cache);
        assertEquals(4, count("fallbacks"));
        assertEquals(0, count("rows"));
    }

    @Test
    void sqlFailureUnknownRollbackAndLostCommitNeverBecomeSingleRetry() throws Exception {
        var outage = new DataAccessResourceFailureException("database unavailable");
        when(mapper.insertGroupLocks(anyList())).thenThrow(outage).thenReturn(1, 2);
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> locks.lock(batch)));
        doThrow(new SQLException("rollback unknown")).when(connection).rollback();
        doThrow(new SQLException("commit unknown")).when(connection).commit();
        assertThrows(TransactionSystemException.class, () -> locks.lock(batch));
        assertThrows(TransactionSystemException.class, () -> locks.lock(batch));
        verify(connection, times(2)).rollback();
        verify(connection).commit();
        verifyNoInteractions(cache);
        assertEquals(0, count("fallbacks"));
        assertEquals(0, count("rows"));
        assertEquals(3, meters.get(METRIC + "duration").timer().count());
    }

    @Test
    void cacheFailureAfterCommitDoesNotOfferAnUnsafeRetry() throws Exception {
        var outage = new DataAccessResourceFailureException("cache unavailable");
        doThrow(outage).when(cache).evictUnusedCouponsBatch(anyList());
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> locks.lock(batch)));
        verify(connection).commit();
        verify(connection, never()).rollback();
        assertEquals(1, count("batches"));
        assertEquals(2, count("rows"));
        assertEquals(0, count("fallbacks"));
    }
}
