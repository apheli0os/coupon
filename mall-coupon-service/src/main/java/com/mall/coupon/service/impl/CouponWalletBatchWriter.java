package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.UserCoupon;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.prepared-wallet", havingValue = "true")
final class CouponWalletBatchWriter {
    private static final String INSERT = "INSERT IGNORE INTO user_coupon (id,user_id,template_id,merchant_id,"
            + "coupon_name,type,discount_value,max_discount_amount,threshold,target,product_code,status,"
            + "expire_time,create_time,update_time) VALUES ";
    private static final String READ = "SELECT id,user_id,template_id,merchant_id,coupon_name,type,discount_value,"
            + "max_discount_amount,threshold,target,product_code,expire_time,create_time FROM user_coupon WHERE user_id IN ";
    private static final String VALUES = "(?,?,?,?,?,?,?,?,?,COALESCE(?,0),?,?,?,?,?)";
    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final Counter bound;

    CouponWalletBatchWriter(DataSource dataSource, MeterRegistry registry) {
        this.dataSource = dataSource;
        jdbc = new JdbcTemplate(dataSource);
        bound = registry.counter("mall.coupon.issue.wallet.bound");
        registry.gauge("mall.coupon.issue.wallet.prepared", this, writer -> writer.enabled() ? 1 : 0);
    }

    boolean enabled() {
        return dataSource instanceof HikariDataSource pool && pool.getDataSource() == null
                && pool.getDataSourceClassName() == null && pool.getJdbcUrl() != null
                && pool.getJdbcUrl().startsWith("jdbc:mysql:");
    }

    List<UserCoupon> insertAndRead(List<UserCoupon> rows) {
        if (!enabled() || rows.isEmpty() || !TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.hasResource(dataSource)) {
            throw new IllegalStateException("Coupon wallet insert requires the local transaction");
        }
        String sql = INSERT + VALUES + ("," + VALUES).repeat(rows.size() - 1);
        jdbc.update(sql, statement -> {
            requireTransaction(statement);
            bind(statement, rows);
        });
        bound.increment(rows.size());
        String ids = "(?" + ",?".repeat(rows.size() - 1) + ")";
        return jdbc.query(READ + ids + " AND id IN " + ids, statement -> {
            requireTransaction(statement);
            int index = 1;
            for (var row : rows) {
                statement.setLong(index++, row.getUserId());
            }
            for (var row : rows) {
                statement.setLong(index++, row.getId());
            }
        }, (result, index) -> read(result));
    }

    private void requireTransaction(PreparedStatement statement) throws SQLException {
        if (!DataSourceUtils.isConnectionTransactional(statement.getConnection(), dataSource)) {
            throw new IllegalStateException("Wallet connection differs from transaction");
        }
    }

    private static UserCoupon read(ResultSet result) throws SQLException {
        var coupon = new UserCoupon();
        coupon.setId(result.getLong("id"));
        coupon.setUserId(result.getLong("user_id"));
        coupon.setTemplateId(result.getLong("template_id"));
        coupon.setMerchantId(result.getObject("merchant_id", Long.class));
        coupon.setCouponName(result.getString("coupon_name"));
        coupon.setType(result.getObject("type", Integer.class));
        coupon.setDiscountValue(result.getBigDecimal("discount_value"));
        coupon.setMaxDiscountAmount(result.getBigDecimal("max_discount_amount"));
        coupon.setThreshold(result.getBigDecimal("threshold"));
        coupon.setTarget(result.getObject("target", Integer.class));
        coupon.setProductCode(result.getString("product_code"));
        coupon.setExpireTime(result.getObject("expire_time", LocalDateTime.class));
        coupon.setCreateTime(result.getObject("create_time", LocalDateTime.class));
        return coupon;
    }

    static void bind(PreparedStatement statement, List<UserCoupon> rows) throws SQLException {
        int index = 1;
        for (var row : rows) {
            statement.setLong(index++, row.getId());
            statement.setLong(index++, row.getUserId());
            statement.setLong(index++, row.getTemplateId());
            statement.setObject(index++, row.getMerchantId());
            statement.setString(index++, row.getCouponName());
            statement.setObject(index++, row.getType());
            statement.setBigDecimal(index++, row.getDiscountValue());
            statement.setBigDecimal(index++, row.getMaxDiscountAmount());
            statement.setBigDecimal(index++, row.getThreshold());
            statement.setObject(index++, row.getTarget());
            statement.setString(index++, row.getProductCode());
            statement.setInt(index++, row.getStatus());
            statement.setObject(index++, row.getExpireTime());
            statement.setObject(index++, row.getCreateTime());
            statement.setObject(index++, row.getUpdateTime());
        }
    }
}
