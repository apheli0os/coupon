package com.mall.coupon.service.impl;

import org.apache.shardingsphere.driver.jdbc.core.connection.ShardingSphereConnection;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.apache.shardingsphere.infra.datanode.DataNodeInfo;
import org.apache.shardingsphere.sharding.api.config.strategy.sharding.StandardShardingStrategyConfiguration;
import org.apache.shardingsphere.sharding.api.sharding.standard.PreciseShardingValue;
import org.apache.shardingsphere.sharding.api.sharding.standard.StandardShardingAlgorithm;
import org.apache.shardingsphere.sharding.rule.ShardingRule;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Collection;
import java.util.function.LongFunction;

final class CouponExpirationRoutes {

    private static final String TABLE = "user_coupon";
    private static final String KEY = "user_id";
    private static final DataNode SINGLE_DATABASE = new DataNode("single", TABLE);

    private CouponExpirationRoutes() {
    }

    static LongFunction<?> forDataSource(DataSource dataSource) {
        try {
            if (!dataSource.isWrapperFor(ShardingSphereDataSource.class)) {
                return userId -> SINGLE_DATABASE;
            }
            try (var connection = dataSource.unwrap(ShardingSphereDataSource.class).getConnection()) {
                var logical = connection.unwrap(ShardingSphereConnection.class);
                return forShardingRule(logical.getContextManager().getDatabase(logical.getCurrentDatabaseName())
                        .getRuleMetaData().getSingleRule(ShardingRule.class));
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to resolve coupon expiration routes", e);
        }
    }

    private static LongFunction<?> forShardingRule(ShardingRule rule) {
        var table = rule.getShardingTable(TABLE);
        var databaseStrategy = rule.getDatabaseShardingStrategyConfiguration(table);
        var tableStrategy = rule.getTableShardingStrategyConfiguration(table);
        if (databaseStrategy instanceof StandardShardingStrategyConfiguration databaseConfig
                && tableStrategy instanceof StandardShardingStrategyConfiguration tableConfig
                && KEY.equals(databaseConfig.getShardingColumn()) && KEY.equals(tableConfig.getShardingColumn())
                && rule.getShardingAlgorithms().get(databaseConfig.getShardingAlgorithmName()) instanceof StandardShardingAlgorithm<?> db
                && rule.getShardingAlgorithms().get(tableConfig.getShardingAlgorithmName()) instanceof StandardShardingAlgorithm<?> tbl) {
            return userId -> {
                String database = route(db, table.getActualDataSourceNames(), table.getDataSourceDataNode(), userId);
                String physicalTable = route(tbl, table.getActualTableNames(database), table.getTableDataNode(), userId);
                return new DataNode(database, physicalTable);
            };
        }
        return Long::valueOf;
    }

    @SuppressWarnings("unchecked")
    private static String route(StandardShardingAlgorithm<?> algorithm, Collection<String> targets, DataNodeInfo node, long userId) {
        return ((StandardShardingAlgorithm<Long>) algorithm).doSharding(targets, new PreciseShardingValue<>(TABLE, KEY, node, userId));
    }
}
