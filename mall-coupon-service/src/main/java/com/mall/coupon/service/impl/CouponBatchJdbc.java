package com.mall.coupon.service.impl;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.SQLException;

final class CouponBatchJdbc {
    private CouponBatchJdbc() { }

    static boolean supported(DataSource source) {
        return source instanceof HikariDataSource pool && pool.getDataSource() == null
                && pool.getDataSourceClassName() == null && pool.getJdbcUrl() != null
                && pool.getJdbcUrl().startsWith("jdbc:mysql:");
    }

    static void requireTransaction(DataSource source) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.hasResource(source)) {
            throw new IllegalStateException("Coupon batch requires a local transaction");
        }
    }

    static void requireBound(DataSource source, PreparedStatement statement) throws SQLException {
        if (!DataSourceUtils.isConnectionTransactional(statement.getConnection(), source)) {
            throw new IllegalStateException("Coupon connection differs from transaction");
        }
    }
}
