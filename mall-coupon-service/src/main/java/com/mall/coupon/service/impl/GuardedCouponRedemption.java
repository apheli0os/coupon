package com.mall.coupon.service.impl;

import com.mall.common.message.OrderPaidMessage;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.CouponSettlementMapper.SettlementKey;
import com.mall.coupon.mapper.UserCouponMapper;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.DependsOn;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

@Component
@DependsOn({"couponSettlementMapper", "userCouponMapper"})
public final class GuardedCouponRedemption {
    private static final String METRIC = "mall.coupon.settlement.guarded.";
    private static final Pattern ORDER = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final String SETTLEMENT = "UPDATE coupon_settlement SET status=1,settle_time=NOW(),update_time=NOW() WHERE status=0 AND (";
    private static final String WALLET = "UPDATE user_coupon SET status=1,use_time=NOW(),update_time=NOW() WHERE status=3 AND (";
    private static final String EXACT_ORDER = "=? AND user_id=? AND order_id=? AND CAST(order_id AS BINARY)=CAST(? AS BINARY))";
    private static final String SETTLEMENT_KEY = "(user_coupon_id" + EXACT_ORDER;
    private static final String WALLET_KEY = "(id" + EXACT_ORDER;
    private final DataSource source;
    private final boolean enabled;
    private final TransactionTemplate local;
    private final JdbcTemplate jdbc;
    private final Counter batches;
    private final Counter rows;
    private final Counter fallbacks;

    GuardedCouponRedemption(DataSource source, TransactionTemplate transactions, ObjectProvider<SqlSessionFactory> sessions,
                            Environment environment, MeterRegistry meters) {
        this.source = source;
        var manager = Objects.requireNonNull(transactions.getTransactionManager());
        enabled = environment.getProperty("mall.coupon.settlement.guarded-redemption", Boolean.class, false)
                && supportsLocalTransactions(source, transactions, sessions, environment);
        local = new TransactionTemplate(manager, transactions);
        local.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        jdbc = new JdbcTemplate(source);
        batches = meters.counter(METRIC + "batches");
        rows = meters.counter(METRIC + "rows");
        fallbacks = meters.counter(METRIC + "fallbacks");
        meters.gauge(METRIC + "enabled", this, guard -> guard.enabled ? 1 : 0);
    }

    static boolean supportsLocalTransactions(DataSource source, TransactionTemplate transactions,
                                             ObjectProvider<SqlSessionFactory> sessions, Environment environment) {
        return !environment.acceptsProfiles(Profiles.of("sharding")) && !transactions.isReadOnly()
                && (transactions.getPropagationBehavior() == TransactionDefinition.PROPAGATION_REQUIRED
                    || transactions.getPropagationBehavior() == TransactionDefinition.PROPAGATION_REQUIRES_NEW)
                && transactions.getTransactionManager() instanceof DataSourceTransactionManager manager && manager.getDataSource() == source
                && singleMysql(source) && sameDatabase(sessions.getIfUnique(), source);
    }

    private static boolean singleMysql(DataSource source) {
        if (!CouponBatchJdbc.supported(source) || !(source instanceof HikariDataSource pool)
                || pool.getDataSourceJNDI() != null || !"com.mysql.cj.jdbc.Driver".equals(pool.getDriverClassName())) {
            return false;
        }
        try {
            var url = URI.create(pool.getJdbcUrl().substring("jdbc:".length()));
            return url.getHost() != null && url.getUserInfo() == null && url.getPath().matches("/[A-Za-z0-9_-]+");
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static boolean sameDatabase(SqlSessionFactory sessions, DataSource source) {
        if (sessions == null || sessions.getConfiguration() == null) {
            return false;
        }
        var config = sessions.getConfiguration();
        var database = config.getEnvironment();
        return database != null && database.getDataSource() == source
                && database.getTransactionFactory() instanceof SpringManagedTransactionFactory
                && config.hasMapper(CouponSettlementMapper.class) && config.hasMapper(UserCouponMapper.class);
    }

    public boolean enabled() {
        return enabled;
    }

    boolean supports(DataSource database, TransactionTemplate transactions) {
        return enabled && source == database && local.getTransactionManager() == transactions.getTransactionManager();
    }

    boolean available() {
        return enabled && outsideTransaction(source);
    }

    static boolean outsideTransaction(DataSource source) {
        return !TransactionSynchronizationManager.isActualTransactionActive()
                && !TransactionSynchronizationManager.isSynchronizationActive() && !TransactionSynchronizationManager.hasResource(source);
    }

    static boolean canonicalOrder(String order) {
        return order != null && ORDER.matcher(order).matches();
    }

    private static List<SettlementKey> candidates(List<OrderPaidMessage> messages) {
        var orders = new HashSet<String>();
        var coupons = new HashSet<Long>();
        var keys = new ArrayList<SettlementKey>(messages.size());
        for (var message : messages) {
            if (message == null || message.getPayTime() == null || message.getOrderId() == null
                    || message.getUserId() == null || message.getUserId() <= 0
                    || message.getCouponId() == null || message.getCouponId() <= 0) {
                return List.of();
            }
            String order = message.getOrderId().trim();
            if (!canonicalOrder(order) || !orders.add(order.toLowerCase(Locale.ROOT)) || !coupons.add(message.getCouponId())) {
                return List.of();
            }
            keys.add(new SettlementKey(message.getUserId(), order, message.getCouponId()));
        }
        return keys;
    }

    List<Long> redeem(List<OrderPaidMessage> messages) {
        if (!available()) {
            return List.of();
        }
        var keys = candidates(messages);
        if (keys.isEmpty()) {
            return List.of();
        }
        int expected = keys.size();
        boolean committed = Objects.requireNonNull(local.execute(status -> {
            if (!status.isNewTransaction()) {
                throw new IllegalStateException("Redemption requires an independent transaction");
            }
            if (update(SETTLEMENT, SETTLEMENT_KEY, keys) != expected || settleWallet(keys) != expected) {
                status.setRollbackOnly();
                return false;
            }
            if (status.isRollbackOnly()) {
                throw new IllegalStateException("Redemption did not commit");
            }
            return true;
        }));
        try {
            if (committed) {
                batches.increment();
                rows.increment(expected);
            } else {
                fallbacks.increment();
            }
        } catch (RuntimeException ignored) {
        }
        return committed ? keys.stream().map(SettlementKey::userId).distinct().toList() : List.of();
    }

    int settleWallet(List<SettlementKey> keys) {
        return update(WALLET, WALLET_KEY, keys);
    }

    private int update(String prefix, String key, List<SettlementKey> keys) {
        CouponBatchJdbc.requireTransaction(source);
        String sql = prefix + key + (" OR " + key).repeat(keys.size() - 1) + ")";
        int updated = jdbc.update(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            int index = 1;
            for (var item : keys) {
                statement.setLong(index++, item.couponId());
                statement.setLong(index++, item.userId());
                statement.setString(index++, item.orderId());
                statement.setString(index++, item.orderId());
            }
        });
        if (updated < 0 || updated > keys.size()) {
            throw new IllegalStateException("Invalid coupon redemption row count");
        }
        return updated;
    }
}
