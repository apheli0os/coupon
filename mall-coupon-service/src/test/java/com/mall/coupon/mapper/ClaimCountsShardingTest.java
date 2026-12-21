package com.mall.coupon.mapper;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ClaimCountsShardingTest {

    @Test
    void reconcilesEveryUserAcrossEightPhysicalTablesAndThreePages() throws Exception {
        try (var first = shard("first"); var second = shard("second")) {
            List<Long> users = LongStream.rangeClosed(1, 513).boxed().toList();
            List<JdbcTemplate> databases = List.of(new JdbcTemplate(first), new JdbcTemplate(second));
            for (long user : users) {
                var db = databases.get((int) ((user / 4) % 2));
                String sql = "INSERT INTO user_coupon_" + user % 4 + " (user_id, template_id) VALUES (?, ?)";
                db.update(sql, user, 99);
                db.update(sql, user, 100);
                db.update(sql, user, 99);
            }
            String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
            byte[] rules = yaml.substring(yaml.indexOf("rules:")).getBytes(StandardCharsets.UTF_8);
            try (var dataSource = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory
                    .createDataSource(Map.of("ds0", first, "ds1", second), rules)) {
                var config = new Configuration(new Environment("coupon", new JdbcTransactionFactory(), dataSource));
                config.addMapper(UserCouponMapper.class);
                config.addMapper(CouponMerchantMapper.class);
                try (var session = new SqlSessionFactoryBuilder().build(config).openSession()) {
                    var members = session.getMapper(CouponMerchantMapper.class);
                    members.bind(7, 99, "hash-1", "version-1");
                    assertEquals(99L, members.findMerchant(7, "version-1"));
                    members.bind(7, 100, "hash-2", "version-2");
                    org.junit.jupiter.api.Assertions.assertNull(members.findMerchant(7, "version-1"));
                    assertEquals(new CouponMerchantMapper.Credential("hash-2", "version-2"), members.credentials(7));
                    var mapper = session.getMapper(UserCouponMapper.class);
                    Long cursor = null;
                    List<Long> actual = new ArrayList<>();
                    for (int expected : List.of(256, 256, 1, 0)) {
                        var rows = mapper.pageClaimCounts(99L, cursor, 256);
                        assertEquals(expected, rows.size());
                        for (var row : rows) {
                            assertEquals(2, ((Number) row.get("cnt")).intValue());
                            cursor = ((Number) row.get("userId")).longValue();
                            actual.add(cursor);
                        }
                    }
                    assertEquals(users, actual);
                }
            }
        }
    }

    private HikariDataSource shard(String name) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:h2:mem:claim_" + name + ";MODE=MySQL;DATABASE_TO_UPPER=false");
        config.setMaximumPoolSize(2);
        HikariDataSource dataSource = new HikariDataSource(config);
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE coupon_template (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_claim_issue (claim_id BIGINT PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_stock_operation (operation_id VARCHAR(36) PRIMARY KEY)");
        jdbc.execute("CREATE TABLE coupon_template_audit_log (id BIGINT)");
        jdbc.execute("CREATE TABLE coupon_merchant_account (user_id BIGINT PRIMARY KEY, merchant_id BIGINT, "
                + "credential_hash VARCHAR(64), binding_version VARCHAR(36))");
        for (int table = 0; table < 4; table++) {
            jdbc.execute("CREATE TABLE user_coupon_" + table + " (user_id BIGINT, template_id BIGINT)");
            jdbc.execute("CREATE TABLE coupon_settlement_" + table + " (user_id BIGINT)");
        }
        return dataSource;
    }
}
