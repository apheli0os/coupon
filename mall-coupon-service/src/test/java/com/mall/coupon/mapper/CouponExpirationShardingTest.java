package com.mall.coupon.mapper;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;
import java.util.UUID;

class CouponExpirationShardingTest {

    @Test
    void drainsAcrossEightShardsAndRecoversFromRaces() throws Exception {
        try (var first = shard(); var second = shard()) {
            CouponExpirationFixture.verifySharded(List.of(first, second), false, false);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MALL_COUPON_EXPIRATION_MYSQL_PORT", matches = "[0-9]+")
    void recordsNativeMysqlPhysicalRoutesAndPlans() throws Exception {
        CouponExpirationFixture.verifyMysql("127.0.0.1",
                Integer.parseInt(System.getenv("MALL_COUPON_EXPIRATION_MYSQL_PORT")),
                System.getenv("MALL_COUPON_EXPIRATION_MYSQL_PASSWORD"), true);
    }

    private HikariDataSource shard() {
        var config = new HikariConfig();
        config.setJdbcUrl("jdbc:h2:mem:expiry_" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_UPPER=false");
        config.setMaximumPoolSize(3);
        return new HikariDataSource(config);
    }
}
