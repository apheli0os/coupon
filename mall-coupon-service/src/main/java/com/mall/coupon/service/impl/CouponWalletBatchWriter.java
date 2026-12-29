package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.UserCoupon;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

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
    private static final int SQL_CACHE_LIMIT = 256;
    private static final String[] INSERT_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] READ_SQL = new String[SQL_CACHE_LIMIT + 1];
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
        return CouponBatchJdbc.supported(dataSource);
    }

    List<UserCoupon> insertAndRead(List<UserCoupon> rows) {
        if (!enabled() || rows.isEmpty()) {
            throw new IllegalArgumentException("Expected a nonempty MySQL wallet batch");
        }
        CouponBatchJdbc.requireTransaction(dataSource);
        int size = rows.size();
        String sql = insertSql(size);
        jdbc.update(sql, statement -> {
            CouponBatchJdbc.requireBound(dataSource, statement);
            bind(statement, rows);
        });
        bound.increment(size);
        return jdbc.query(readSql(size), statement -> {
            CouponBatchJdbc.requireBound(dataSource, statement);
            int index = 1;
            for (var row : rows) {
                statement.setLong(index++, row.getUserId());
            }
            for (var row : rows) {
                statement.setLong(index++, row.getId());
            }
        }, (result, index) -> read(result));
    }

    private static String insertSql(int size) {
        if (size <= SQL_CACHE_LIMIT) {
            String cached = INSERT_SQL[size];
            if (cached != null) {
                return cached;
            }
            String built = INSERT + VALUES + ("," + VALUES).repeat(size - 1);
            INSERT_SQL[size] = built;
            return built;
        }
        return INSERT + VALUES + ("," + VALUES).repeat(size - 1);
    }

    private static String readSql(int size) {
        if (size <= SQL_CACHE_LIMIT) {
            String cached = READ_SQL[size];
            if (cached != null) {
                return cached;
            }
            String ids = "(?" + ",?".repeat(size - 1) + ")";
            String built = READ + ids + " AND id IN " + ids;
            READ_SQL[size] = built;
            return built;
        }
        String ids = "(?" + ",?".repeat(size - 1) + ")";
        return READ + ids + " AND id IN " + ids;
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
        LocalDateTime lastExpire = null;
        String lastExpireText = null;
        LocalDateTime lastCreate = null;
        String lastCreateText = null;
        LocalDateTime lastUpdate = null;
        String lastUpdateText = null;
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
            LocalDateTime expire = row.getExpireTime();
            if (canFormatWholeSecond(expire)) {
                if (!expire.equals(lastExpire)) {
                    lastExpire = expire;
                    lastExpireText = formatWholeSecond(expire);
                }
                statement.setString(index++, lastExpireText);
            } else {
                statement.setObject(index++, expire);
            }
            LocalDateTime create = row.getCreateTime();
            if (canFormatWholeSecond(create)) {
                if (!create.equals(lastCreate)) {
                    lastCreate = create;
                    lastCreateText = formatWholeSecond(create);
                }
                statement.setString(index++, lastCreateText);
            } else {
                statement.setObject(index++, create);
            }
            LocalDateTime update = row.getUpdateTime();
            if (canFormatWholeSecond(update)) {
                if (update.equals(lastCreate)) {
                    statement.setString(index++, lastCreateText);
                } else {
                    if (!update.equals(lastUpdate)) {
                        lastUpdate = update;
                        lastUpdateText = formatWholeSecond(update);
                    }
                    statement.setString(index++, lastUpdateText);
                }
            } else {
                statement.setObject(index++, update);
            }
        }
    }

    private static boolean canFormatWholeSecond(LocalDateTime time) {
        return time != null && time.getNano() == 0 && time.getYear() >= 1000 && time.getYear() <= 9999;
    }

    static String formatWholeSecond(LocalDateTime time) {
        char[] chars = new char[19];
        int year = time.getYear();
        chars[0] = (char) ('0' + year / 1000 % 10);
        chars[1] = (char) ('0' + year / 100 % 10);
        chars[2] = (char) ('0' + year / 10 % 10);
        chars[3] = (char) ('0' + year % 10);
        chars[4] = '-';
        putTwoDigits(chars, 5, time.getMonthValue());
        chars[7] = '-';
        putTwoDigits(chars, 8, time.getDayOfMonth());
        chars[10] = ' ';
        putTwoDigits(chars, 11, time.getHour());
        chars[13] = ':';
        putTwoDigits(chars, 14, time.getMinute());
        chars[16] = ':';
        putTwoDigits(chars, 17, time.getSecond());
        return new String(chars);
    }

    private static void putTwoDigits(char[] chars, int offset, int value) {
        chars[offset] = (char) ('0' + value / 10);
        chars[offset + 1] = (char) ('0' + value % 10);
    }
}
