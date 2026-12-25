package com.mall.order.service;

import com.mall.order.domain.dto.LocalPayment.Delivery;
import org.apache.shardingsphere.driver.jdbc.core.connection.ShardingSphereConnection;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.apache.shardingsphere.infra.datanode.DataNodeInfo;
import org.apache.shardingsphere.sharding.api.config.strategy.sharding.StandardShardingStrategyConfiguration;
import org.apache.shardingsphere.sharding.api.sharding.standard.PreciseShardingValue;
import org.apache.shardingsphere.sharding.api.sharding.standard.StandardShardingAlgorithm;
import org.apache.shardingsphere.sharding.rule.ShardingRule;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;

public final class OrderShardRouting {

    public static final String PROPERTY = "mall.order.sharding.shard-grouped-optimizations";
    private static final String ORDER_TABLE = "seckill_order";
    private static final String CHARGE_TABLE = "local_channel_charge";
    private static final String LEDGER_TABLE = "order_payment_ledger";
    private static final String SHARD_COLUMN = "user_id";

    public record ShardKey(int database, int table) implements Comparable<ShardKey> {
        public static final ShardKey SINGLE = new ShardKey(0, 0);

        @Override
        public int compareTo(ShardKey other) {
            int db = Integer.compare(database, other.database);
            return db != 0 ? db : Integer.compare(table, other.table);
        }
    }

    private OrderShardRouting() {
    }

    public static boolean sharded(Environment environment) {
        return environment != null && environment.acceptsProfiles(Profiles.of("sharding"));
    }

    public static boolean shardGroupedEnabled(Environment environment) {
        return !sharded(environment)
                || Boolean.TRUE.equals(environment.getProperty(PROPERTY, Boolean.class, false));
    }

    public static boolean combinedPaymentReadEnabled(Environment environment) {
        return environment != null && shardGroupedEnabled(environment)
                && environment.getProperty("mall.order.payment.combined-read", Boolean.class, false);
    }

    public static int databaseShard(long userId) {
        return Math.floorMod(Math.floorDiv(userId, 4L), 2);
    }

    public static int tableShard(long userId) {
        return Math.floorMod(userId, 4);
    }

    public static ShardKey tableKey(boolean sharded, long userId) {
        return sharded ? new ShardKey(databaseShard(userId), tableShard(userId)) : ShardKey.SINGLE;
    }

    public static int tableSlot(boolean sharded, long userId) {
        return sharded ? databaseShard(userId) * 4 + tableShard(userId) : 0;
    }

    public static boolean sameTableShard(boolean sharded, List<Delivery> deliveries) {
        if (deliveries == null || deliveries.isEmpty()) {
            return false;
        }
        if (!sharded) {
            return true;
        }
        Delivery first = deliveries.get(0);
        if (first == null) {
            return false;
        }
        ShardKey expected = tableKey(true, first.userId());
        for (int i = 1; i < deliveries.size(); i++) {
            Delivery current = deliveries.get(i);
            if (current == null || !expected.equals(tableKey(true, current.userId()))) {
                return false;
            }
        }
        return true;
    }

    public static boolean verifyShardingTopology(DataSource dataSource) {
        if (dataSource == null) {
            return false;
        }
        try {
            if (!dataSource.isWrapperFor(ShardingSphereDataSource.class)) {
                return false;
            }
            try (var connection = dataSource.unwrap(ShardingSphereDataSource.class).getConnection()) {
                var logical = connection.unwrap(ShardingSphereConnection.class);
                var rule = logical.getContextManager().getDatabase(logical.getCurrentDatabaseName())
                        .getRuleMetaData().getSingleRule(ShardingRule.class);
                for (long userId = 1L; userId <= 16L; userId++) {
                    String expectedDb = "ds" + databaseShard(userId);
                    String expectedOrderTable = ORDER_TABLE + "_" + tableShard(userId);
                    if (!expectedDb.equals(routeDatabase(rule, ORDER_TABLE, userId))
                            || !expectedOrderTable.equals(routeTable(rule, ORDER_TABLE, expectedDb, userId))
                            || !expectedDb.equals(routeDatabase(rule, CHARGE_TABLE, userId))
                            || !expectedDb.equals(routeDatabase(rule, LEDGER_TABLE, userId))) {
                        return false;
                    }
                }
                return true;
            }
        } catch (SQLException | RuntimeException failure) {
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private static String routeDatabase(ShardingRule rule, String tableName, long userId) {
        var table = rule.getShardingTable(tableName);
        var strategy = rule.getDatabaseShardingStrategyConfiguration(table);
        if (!(strategy instanceof StandardShardingStrategyConfiguration config)
                || !SHARD_COLUMN.equals(config.getShardingColumn())) {
            throw new IllegalStateException("Unexpected database sharding strategy for " + tableName);
        }
        var algorithm = (StandardShardingAlgorithm<Long>) rule.getShardingAlgorithms().get(config.getShardingAlgorithmName());
        return doRoute(algorithm, table.getActualDataSourceNames(), table.getDataSourceDataNode(), tableName, userId);
    }

    @SuppressWarnings("unchecked")
    private static String routeTable(ShardingRule rule, String tableName, String database, long userId) {
        var table = rule.getShardingTable(tableName);
        var strategy = rule.getTableShardingStrategyConfiguration(table);
        if (!(strategy instanceof StandardShardingStrategyConfiguration config)
                || !SHARD_COLUMN.equals(config.getShardingColumn())) {
            throw new IllegalStateException("Unexpected table sharding strategy for " + tableName);
        }
        var algorithm = (StandardShardingAlgorithm<Long>) rule.getShardingAlgorithms().get(config.getShardingAlgorithmName());
        return doRoute(algorithm, table.getActualTableNames(database), table.getTableDataNode(), tableName, userId);
    }

    private static String doRoute(StandardShardingAlgorithm<Long> algorithm, Collection<String> targets,
                                  DataNodeInfo node, String tableName, long userId) {
        return algorithm.doSharding(targets, new PreciseShardingValue<>(tableName, SHARD_COLUMN, node, userId));
    }
}
