package com.mall.coupon.service.impl;

import com.mall.coupon.mapper.UserCouponMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponClaimCountPagesTest {
    private final HikariDataSource source = mock();
    private final Connection connection = mock();
    private final PreparedStatement statement = mock();
    private final ResultSet rows = mock();
    private final UserCouponMapper coupons = mock();

    private void configure() throws Exception {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://localhost/coupons");
        when(source.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(rows);
    }

    @Test
    void fullPageHasAnExclusiveCursorAndNoLiveDatabaseResources() throws Exception {
        configure();
        var index = new AtomicInteger();
        when(rows.next()).thenAnswer(invocation -> index.incrementAndGet() <= 1024);
        when(rows.getLong(1)).thenAnswer(invocation -> 2L * index.get());
        when(rows.getLong(2)).thenAnswer(invocation -> index.longValue() + 1);
        var metrics = new SimpleMeterRegistry();
        try {
            var reader = new CouponClaimCountPages(coupons, source, metrics, true);
            var page = reader.read(7L, null);
            verify(rows).close();
            verify(statement).close();
            verify(connection).close();
            verify(statement).setLong(1, 7L);
            verify(statement).setInt(2, 1024);
            assertEquals(2048L, page.next());
            assertEquals(List.of("512", "514"), page.users(255, 257));
            assertEquals(258L, page.count(256));
            assertThrows(UnsupportedOperationException.class, () -> page.users(0, 3).clear());
            assertNull(reader.read(7L, page.next()).next());
            verify(statement).setLong(2, 2048L);
            verify(statement).setInt(3, 1024);
            verifyNoInteractions(coupons);
            assertEquals(1024, metrics.get("mall.coupon.reconcile.page.size").gauge().value());
            assertEquals(2, metrics.get("mall.coupon.reconcile.page").timer().count());
            assertEquals(1024, metrics.get("mall.coupon.reconcile.scanned.users").counter().count());
        } finally {
            metrics.close();
        }
    }

    @Test
    void disabledOrRoutedDataSourcesUseOnlyTheOriginalMapper() {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://localhost/coupons");
        when(coupons.pageClaimCounts(11L, 3L, 256)).thenReturn(List.of(Map.of("userId", 9L, "cnt", 2L)));
        for (var reader : List.of(new CouponClaimCountPages(coupons, source, null, false),
                new CouponClaimCountPages(coupons, mock(DataSource.class), null, true))) {
            var page = reader.read(11L, 3L);
            assertEquals(1, page.size());
            assertEquals(List.of("9"), page.users(0, 1));
            assertNull(page.next());
            assertEquals(2, page.count(0));
            assertThrows(IndexOutOfBoundsException.class, () -> page.count(1));
        }
        verifyNoInteractions(source);
    }

    @Test
    void refusesMalformedOrNonProgressingDatabaseRows() throws Exception {
        configure();
        var reader = new CouponClaimCountPages(coupons, source, null, true);
        when(rows.next()).thenReturn(true);
        when(rows.getLong(1)).thenReturn(9L, 12L, 12L, 14L, 16L);
        when(rows.getLong(2)).thenReturn(1L, 1L, 2L, 0L);
        when(rows.wasNull()).thenReturn(false, false, false, false, true);
        for (int attempt = 0; attempt < 4; attempt++) {
            assertThrows(DataIntegrityViolationException.class, () -> reader.read(7L, 9L));
        }
        verifyNoInteractions(coupons);
    }
}
