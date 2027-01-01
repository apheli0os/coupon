package com.mall.coupon.service.impl;

import org.redisson.api.RedissonClient;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

final class RedisWalletTrial {
    private RedisWalletTrial() { }

    static String requireIsolated(DataSource source, Environment environment, StringRedisTemplate redis,
                                  RedissonClient redisson, int batchSize) {
        var config = redisson.getConfig();
        String url = DirectCouponWallet.singleMysql(source).getJdbcUrl();
        String redisAddress = url.startsWith("jdbc:mysql://127.0.0.1:23406/") ? "redis://127.0.0.1:23479" : "redis://127.0.0.1:24479";
        if (!environment.acceptsProfiles(Profiles.of("dev & redis-wallet-trial & !direct-wallet-trial & !sharding & !ha & !cluster"))
                || !"true".equals(environment.getProperty("GITHUB_ACTIONS"))
                || !"github-hosted".equals(environment.getProperty("RUNNER_ENVIRONMENT"))
                || !"127.0.0.1".equals(environment.getProperty("server.address"))
                || environment.getProperty("mall.coupon.issue.bucket-count", Integer.class, 1) != 1
                || batchSize > RedisCouponWallet.MAX_BATCH
                || !url.matches("jdbc:mysql://127[.]0[.]0[.]1:(23406|24406)/mall_coupon([?].*)?")
                || !(redis.getConnectionFactory() instanceof RedissonConnectionFactory)
                || !config.isSingleConfig() || config.useSingleServer().getDatabase() != 0
                || !redisAddress.equals(config.useSingleServer().getAddress())) {
            throw new IllegalStateException("Redis wallet requires its isolated hosted comparison stack");
        }
        String epoch = redis.execute((RedisCallback<String>) client -> {
            var server = client.serverCommands();
            var process = server.info("server").getProperty("run_id");
            var replication = server.info("replication");
            boolean durable = "yes".equals(server.getConfig("appendonly").getProperty("appendonly"))
                    && "always".equals(server.getConfig("appendfsync").getProperty("appendfsync"))
                    && "noeviction".equals(server.getConfig("maxmemory-policy").getProperty("maxmemory-policy"))
                    && "master".equals(replication.getProperty("role"))
                    && "0".equals(replication.getProperty("connected_slaves"))
                    && "0".equals(server.info("cluster").getProperty("cluster_enabled"));
            return durable && process != null && process.equals(server.info("server").getProperty("run_id"))
                    ? process + ":" + replication.getProperty("master_replid") : null;
        });
        var durableWallet = new JdbcTemplate(source).queryForObject("""
                SELECT (FIND_IN_SET('STRICT_TRANS_TABLES', @@SESSION.sql_mode) > 0
                        OR FIND_IN_SET('STRICT_ALL_TABLES', @@SESSION.sql_mode) > 0)
                   AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
                               AND table_name='coupon_template' AND column_name='redis_issue_epoch')
                   AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
                               AND table_name='user_coupon' AND column_name='request_key'
                               AND collation_name='ascii_bin' AND is_nullable='YES')
                   AND (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                        FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='user_coupon'
                        AND index_name='uk_wallet_request' AND non_unique=0 AND sub_part IS NULL)
                       ='template_id,user_id,request_key'
                """, Boolean.class);
        if (epoch == null || !epoch.matches("[a-f0-9]{40}:[a-f0-9]{40}") || !Boolean.TRUE.equals(durableWallet)) {
            throw new IllegalStateException("Redis wallet requires fsynced standalone Redis, strict SQL mode and an original-key wallet schema");
        }
        return epoch;
    }
}
