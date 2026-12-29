package com.mall.coupon.service.impl;

import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponSettlementMapper;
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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class GuardedCouponRedemptionTest {
    private static final String FLAG = "mall.coupon.settlement.guarded-redemption";
    private static final String METRIC = "mall.coupon.settlement.guarded.";
    private final HikariDataSource source = mock();
    private final Connection connection = mock();
    private final PreparedStatement settlement = mock();
    private final PreparedStatement wallet = mock();
    private final ObjectProvider<SqlSessionFactory> sessions = mock();
    private final Configuration configuration = mock();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CouponSettlementMapper settlements = mock();
    private final UserCouponMapper coupons = mock();
    private final UserCouponCacheService cache = mock();
    private final MockEnvironment environment = new MockEnvironment().withProperty(FLAG, "true");
    private final TransactionTemplate transactions = new TransactionTemplate(new DataSourceTransactionManager(source));
    private final OrderPaidMessage first = paid(10L, " ORD-A ", 70);
    private final OrderPaidMessage second = paid(10L, "ORD-B", 71);
    private CouponSettlementServiceImpl service;

    @BeforeEach
    void setup() throws Exception {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:3306/mall_coupon?serverTimezone=Asia/Shanghai");
        when(source.getDriverClassName()).thenReturn("com.mysql.cj.jdbc.Driver");
        when(source.getConnection()).thenReturn(connection);
        when(connection.getAutoCommit()).thenReturn(true);
        when(connection.prepareStatement(startsWith("UPDATE coupon_settlement "))).thenReturn(settlement);
        when(connection.prepareStatement(startsWith("UPDATE user_coupon "))).thenReturn(wallet);
        when(settlement.getConnection()).thenReturn(connection);
        when(wallet.getConnection()).thenReturn(connection);
        SqlSessionFactory factory = mock();
        when(sessions.getIfUnique()).thenReturn(factory);
        when(factory.getConfiguration()).thenReturn(configuration);
        when(configuration.hasMapper(CouponSettlementMapper.class)).thenReturn(true);
        when(configuration.hasMapper(UserCouponMapper.class)).thenReturn(true);
        when(configuration.getEnvironment()).thenReturn(database(source));
        ObjectProvider<DataSource> sources = mock();
        when(sources.getIfAvailable()).thenReturn(source);
        service = new CouponSettlementServiceImpl(settlements, coupons, mock(), transactions, mock(), cache, sources, null);
        service.configureRedemption(guard(environment));
    }

    @AfterEach
    void close() {
        meters.close();
    }

    private static org.apache.ibatis.mapping.Environment database(DataSource dataSource) {
        return new org.apache.ibatis.mapping.Environment("test", new SpringManagedTransactionFactory(), dataSource);
    }

    private GuardedCouponRedemption guard(MockEnvironment options) {
        return new GuardedCouponRedemption(source, transactions, sessions, options, meters);
    }

    private static OrderPaidMessage paid(Long user, String order, long coupon) {
        var message = new OrderPaidMessage();
        message.setUserId(user);
        message.setOrderId(order);
        message.setCouponId(coupon);
        message.setPayTime(LocalDateTime.of(2026, 1, 1, 0, 0));
        return message;
    }

    private static CouponSettlement prior(int status) {
        var row = new CouponSettlement();
        row.setId(900L);
        row.setUserId(10L);
        row.setOrderId("ORD-A");
        row.setUserCouponId(70L);
        row.setStatus(status);
        return row;
    }

    private double count(String metric) {
        return meters.get(METRIC + metric).counter().count();
    }

    @Test
    void defaultShardedUnverifiedAndNonLocalSourcesNeverEnableDirectWrites() throws Exception {
        assertFalse(guard(new MockEnvironment()).enabled());
        var sharded = new MockEnvironment().withProperty(FLAG, "true");
        sharded.setActiveProfiles("sharding");
        assertFalse(guard(sharded).enabled());
        assertTrue(guard(environment).enabled());
        var other = mock(HikariDataSource.class);
        var different = new TransactionTemplate(new DataSourceTransactionManager(other));
        assertFalse(new GuardedCouponRedemption(source, different, sessions, environment, meters).enabled());
        var unsupported = new TransactionTemplate(transactions.getTransactionManager());
        unsupported.setPropagationBehavior(TransactionTemplate.PROPAGATION_NOT_SUPPORTED);
        assertFalse(new GuardedCouponRedemption(source, unsupported, sessions, environment, meters).enabled());
        assertFalse(guard(environment).supports(other, transactions));
        assertFalse(guard(environment).supports(source, different));
        when(configuration.getEnvironment()).thenReturn(database(other));
        assertFalse(guard(environment).enabled());
        when(configuration.getEnvironment()).thenReturn(database(source));
        when(configuration.hasMapper(UserCouponMapper.class)).thenReturn(false);
        assertFalse(guard(environment).enabled());
        when(configuration.hasMapper(UserCouponMapper.class)).thenReturn(true);
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://host1,host2/mall_coupon");
        assertFalse(guard(environment).enabled());
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql:replication://host1,host2/mall_coupon");
        assertFalse(guard(environment).enabled());
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://host1/mall_coupon");
        when(sessions.getIfUnique()).thenReturn(null);
        assertFalse(guard(environment).enabled());
        verify(source, never()).getConnection();
    }

    @Test
    void conflictingAndLegacyKeysBypassTheAttemptAndDoNotCountAsRolledBack() throws Exception {
        var guard = guard(environment);
        var legacy = paid(10L, "old", 90L);
        legacy.setPayTime(null);
        for (var invalid : List.of(first, paid(11L, "ord-a", 72L), paid(11L, "NEW", 70L), legacy,
                paid(null, "no-user", 73L), paid(0L, "zero", 74L), paid(10L, "invalid key", 74L),
                paid(10L, "key", 0L), paid(10L, "X".repeat(65), 80L))) {
            assertTrue(guard.redeem(List.of(first, invalid)).isEmpty());
        }
        verify(source, never()).getConnection();
        transactions.executeWithoutResult(tx -> {
            assertFalse(guard.available());
            assertTrue(guard.redeem(List.of(first)).isEmpty());
        });
        verifyNoInteractions(settlement, wallet);
        assertEquals(0, count("fallbacks"));
        assertEquals(0, count("rows"));
    }

    @Test
    void bindsAllKeysAndCreditsOnlyTheCommittedRowsBeforeInvalidatingTheDistinctBuyer() throws Exception {
        when(settlement.executeUpdate()).thenReturn(2);
        when(wallet.executeUpdate()).thenReturn(2);
        service.settleBatchByOrders(List.of(first, second));
        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(connection, times(2)).prepareStatement(sql.capture());
        var statements = sql.getAllValues();
        assertTrue(statements.get(0).contains("WHERE status=0 AND ((user_coupon_id=? AND user_id=? AND order_id=?"));
        assertTrue(statements.get(1).contains("WHERE status=3 AND ((id=? AND user_id=? AND order_id=?"));
        for (var query : statements) {
            assertFalse(query.contains("ORD-A"));
            assertEquals(8, query.chars().filter(c -> c == '?').count());
            assertEquals(2, query.split("CAST\\(order_id AS BINARY\\)=CAST\\(\\? AS BINARY\\)", -1).length - 1);
        }
        for (var statement : List.of(settlement, wallet)) {
            verify(statement).setLong(1, 70L);
            verify(statement).setLong(2, 10L);
            verify(statement).setString(3, "ORD-A");
            verify(statement).setString(4, "ORD-A");
            verify(statement).setLong(5, 71L);
            verify(statement).setLong(6, 10L);
            verify(statement).setString(7, "ORD-B");
            verify(statement).setString(8, "ORD-B");
        }
        var order = inOrder(settlement, wallet, connection, cache);
        order.verify(settlement).executeUpdate();
        order.verify(wallet).executeUpdate();
        order.verify(connection).commit();
        order.verify(cache).evictUnusedCouponsBatch(List.of(10L));
        verifyNoInteractions(settlements, coupons);
        assertEquals(1, count("batches"));
        assertEquals(2, count("rows"));
        assertEquals(0, count("fallbacks"));
    }

    @Test
    void walletShortWriteCompletesRollbackBeforeRereadingARefundInAnIndependentTransaction() throws Exception {
        when(settlement.executeUpdate()).thenReturn(1);
        when(wallet.executeUpdate()).thenReturn(0);
        when(settlements.selectByOrderAndCoupon(10L, "ORD-A", 70L)).thenReturn(prior(CouponEnums.SETTLEMENT_REFUNDED));
        service.settleBatchByOrders(List.of(first));
        var order = inOrder(source, connection, wallet, settlements);
        order.verify(wallet).executeUpdate();
        order.verify(connection).rollback();
        order.verify(source).getConnection();
        order.verify(settlements).selectByOrderAndCoupon(10L, "ORD-A", 70L);
        order.verify(connection).commit();
        verifyNoInteractions(coupons, cache);
        assertEquals(0, count("rows"));
        assertEquals(1, count("fallbacks"));
    }

    @Test
    void rollbackFailureAndUnknownCommitNeverDispatchFallbackOrCacheInvalidation() throws Exception {
        when(settlement.executeUpdate()).thenReturn(0, 1);
        when(wallet.executeUpdate()).thenReturn(1);
        doThrow(new SQLException("rollback unknown")).when(connection).rollback();
        doThrow(new SQLException("commit unknown")).when(connection).commit();
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThrows(TransactionSystemException.class, () -> service.settleBatchByOrders(List.of(first)));
        }
        verify(connection).rollback();
        verify(connection).commit();
        verify(wallet).executeUpdate();
        verifyNoInteractions(settlements, coupons, cache);
        assertEquals(0, count("fallbacks"));
        assertEquals(0, count("rows"));
        assertEquals(0, count("batches"));
    }

    @Test
    void sqlConflictUnboundStatementAndUnexpectedCountsAreErrorsNotShortWrites() throws Exception {
        var conflict = new DataIntegrityViolationException("conflict");
        when(settlement.executeUpdate()).thenThrow(conflict).thenReturn(2, -1, 1);
        assertSame(conflict, assertThrows(DataIntegrityViolationException.class, () -> service.settleBatchByOrders(List.of(first))));
        when(wallet.getConnection()).thenReturn(mock(Connection.class));
        for (int attempt = 0; attempt < 3; attempt++) {
            assertThrows(IllegalStateException.class, () -> service.settleBatchByOrders(List.of(first)));
        }
        verify(wallet, never()).executeUpdate();
        verify(connection, times(4)).rollback();
        verifyNoInteractions(settlements, coupons, cache);
        assertEquals(0, count("fallbacks"));
    }

    @Test
    void aMissingSettlementDoesNotInvalidateAnUnverifiedWallet() throws Exception {
        service.settleBatchByOrders(List.of(first));
        verify(settlements).selectByOrderAndCoupon(10L, "ORD-A", 70L);
        verifyNoInteractions(wallet, coupons, cache);
        verify(connection).rollback();
        assertEquals(1, count("fallbacks"));
        assertEquals(0, count("rows"));
    }

    @Test
    void caseInsensitiveLookupCannotAuthorizeFallbackWithAnotherOrder() throws Exception {
        var alias = prior(CouponEnums.SETTLEMENT_LOCKED);
        alias.setOrderId("ord-a");
        when(settlements.selectByOrderAndCoupon(10L, "ORD-A", 70L)).thenReturn(alias);
        assertThrows(DataIntegrityViolationException.class, () -> service.settleBatchByOrders(List.of(first)));
        verify(connection, times(2)).rollback();
        verify(settlements, never()).advanceToSettled(any(), any());
        verifyNoInteractions(wallet, coupons, cache);
        assertEquals(1, count("fallbacks"));
    }
}
