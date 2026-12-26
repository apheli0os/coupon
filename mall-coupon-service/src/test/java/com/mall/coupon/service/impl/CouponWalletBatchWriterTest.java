package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.UserCouponMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponWalletBatchWriterTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final HikariDataSource source = mock();
    private final Connection connection = mock();
    private final PreparedStatement statement = mock();
    private final PreparedStatement select = mock();
    private final ResultSet result = mock();
    private final UserCouponMapper coupons = mock();
    private final CouponIssueTransactions transactions = new CouponIssueTransactions(new DataSourceTransactionManager(source));
    private final CouponIssueWallet wallet = new CouponIssueWallet(coupons, transactions, source);
    private final CouponWalletBatchWriter writer = new CouponWalletBatchWriter(source, registry);
    private final LocalDateTime now = LocalDateTime.of(2026, 1, 1, 10, 0);

    @AfterEach
    void release() {
        registry.close();
    }

    private void configure() throws Exception {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://localhost/coupons");
        when(source.getConnection()).thenReturn(connection);
        when(connection.getAutoCommit()).thenReturn(true);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(connection.prepareStatement(startsWith("SELECT"))).thenReturn(select);
        when(statement.getConnection()).thenReturn(connection);
        when(select.getConnection()).thenReturn(connection);
        when(select.executeQuery()).thenReturn(result);
        wallet.configureWriter(writer);
    }

    private CouponTemplate template() {
        var template = new CouponTemplate();
        template.setId(11L);
        template.setName("coupon ?, 'sale'");
        template.setType(1);
        template.setDiscountValue(new BigDecimal("1.50"));
        template.setValidDays(7);
        template.setEndTime(now.plusDays(14));
        return template;
    }

    @Test
    void writesOnlyParametersAndChecksEveryReceiptEvenWhenOneInsertWasIgnored() throws Exception {
        configure();
        var template = template();
        var first = CouponIssueSnapshot.create(template, 12, 31, now);
        template.setMerchantId(44L);
        template.setThreshold(new BigDecimal("20.00"));
        template.setProductCode("sku-2");
        var second = CouponIssueSnapshot.create(template, 13, 32, now);
        when(statement.executeUpdate()).thenReturn(1);
        when(result.next()).thenReturn(true, true, false);
        when(result.getLong("id")).thenReturn(32L, 31L);
        when(result.getLong("user_id")).thenReturn(13L, 12L);
        when(result.getLong("template_id")).thenReturn(11L);
        when(result.getObject("merchant_id", Long.class)).thenReturn(44L, null);
        when(result.getString("coupon_name")).thenReturn(first.getCouponName());
        when(result.getObject("type", Integer.class)).thenReturn(first.getType());
        when(result.getBigDecimal("discount_value")).thenReturn(first.getDiscountValue());
        when(result.getBigDecimal("threshold")).thenReturn(second.getThreshold(), null);
        when(result.getObject("target", Integer.class)).thenReturn(first.getTarget());
        when(result.getString("product_code")).thenReturn("sku-2", null);
        when(result.getObject("expire_time", LocalDateTime.class)).thenReturn(first.getExpireTime());
        when(result.getObject("create_time", LocalDateTime.class)).thenReturn(now);
        wallet.materialize(List.of(first, second));
        var sql = ArgumentCaptor.forClass(String.class);
        verify(connection, times(2)).prepareStatement(sql.capture());
        assertFalse(sql.getAllValues().get(0).contains("sale"));
        assertEquals(30, sql.getAllValues().get(0).chars().filter(c -> c == '?').count());
        assertEquals(4, sql.getAllValues().get(1).chars().filter(c -> c == '?').count());
        verify(select).setLong(1, 12L);
        verify(select).setLong(2, 13L);
        verify(select).setLong(3, 31L);
        verify(select).setLong(4, 32L);
        verify(statement).setLong(1, 31L);
        verify(statement).setObject(4, null);
        verify(statement).setString(5, first.getCouponName());
        verify(statement).setObject(13, now.plusDays(7));
        verify(statement).setLong(16, 32L);
        verify(statement).setLong(17, 13L);
        verify(statement).setObject(19, 44L);
        verify(statement).setBigDecimal(24, second.getThreshold());
        verify(statement).setString(26, "sku-2");
        verify(statement).setObject(30, now);
        verify(connection).commit();
        verify(coupons, never()).batchInsertIgnore(anyList());
        assertEquals(2, registry.get("mall.coupon.issue.wallet.bound").counter().count());
    }

    @Test
    void rejectsForeignConnectionsAndNeverFallsThroughToAnotherWrite() throws Exception {
        configure();
        when(statement.getConnection()).thenReturn(mock(Connection.class));
        var entry = CouponIssueSnapshot.create(template(), 12, 31, now);
        assertThrows(IllegalStateException.class, () -> wallet.materialize(List.of(entry)));
        verify(connection).rollback();
        verify(statement, never()).executeUpdate();
        verify(coupons, never()).batchInsertIgnore(anyList());
        assertEquals(0, registry.get("mall.coupon.issue.wallet.bound").counter().count());
    }

    @Test
    void successfulUpdateCountDoesNotPermitMissingWalletRows() throws Exception {
        configure();
        when(statement.executeUpdate()).thenReturn(1);
        var entry = CouponIssueSnapshot.create(template(), 12, 31, now);
        assertThrows(DataIntegrityViolationException.class, () -> wallet.materialize(List.of(entry)));
        verify(connection).rollback();
        verify(connection, never()).commit();
    }

    @Test
    void nonMysqlAndWrappedDataSourcesRetainMapperAndManualWritesRequireATransaction() throws Exception {
        configure();
        assertTrue(writer.enabled());
        var entry = CouponIssueSnapshot.create(template(), 12, 31, now);
        UserCoupon row = CouponIssueSnapshot.wallet(entry);
        assertThrows(IllegalStateException.class, () -> writer.insertAndRead(List.of(row)));
        when(source.getJdbcUrl()).thenReturn("jdbc:shardingsphere:classpath:config.yaml");
        assertFalse(writer.enabled());
        assertFalse(new CouponWalletBatchWriter(mock(DataSource.class), registry).enabled());
        when(coupons.issuedCoupons(anyList(), anyList())).thenReturn(List.of(row));
        wallet.materialize(List.of(entry));
        verify(coupons).batchInsertIgnore(List.of(row));
        verify(connection, never()).prepareStatement(anyString());
        verify(connection).commit();
    }
}
