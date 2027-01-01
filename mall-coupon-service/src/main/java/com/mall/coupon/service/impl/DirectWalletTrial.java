package com.mall.coupon.service.impl;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

final class DirectWalletTrial {
    private DirectWalletTrial() { }

    static void requireIsolated(DataSource source, Environment environment) {
        if (!environment.acceptsProfiles(Profiles.of("dev & direct-wallet-trial & !sharding"))
                || !"true".equals(environment.getProperty("GITHUB_ACTIONS"))
                || !"github-hosted".equals(environment.getProperty("RUNNER_ENVIRONMENT"))
                || !"127.0.0.1".equals(environment.getProperty("server.address"))
                || environment.getProperty("mall.coupon.issue.bucket-count", Integer.class, 1) != 1
                || !(source instanceof HikariDataSource pool) || !CouponBatchJdbc.supported(source)
                || !pool.getJdbcUrl().matches("jdbc:mysql://127[.]0[.]0[.]1:(23406|24406)/mall_coupon([?].*)?")) {
            throw new IllegalStateException("Direct wallet comparison requires its isolated single-database runner");
        }
        var clean = new JdbcTemplate(source).queryForObject("""
                SELECT NOT EXISTS (SELECT 1 FROM coupon_template
                                    WHERE direct_wallet <> 0 OR id NOT IN (1001,1002) OR received <> 0)
                   AND NOT EXISTS (SELECT 1 FROM coupon_template_bucket)
                   AND NOT EXISTS (SELECT 1 FROM coupon_claim_issue)
                   AND NOT EXISTS (SELECT 1 FROM user_coupon)
                   AND EXISTS (SELECT 1 FROM information_schema.columns
                               WHERE table_schema=DATABASE() AND table_name='user_coupon'
                               AND column_name='request_key' AND collation_name='ascii_bin' AND is_nullable='NO')
                   AND (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                        FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='user_coupon'
                        AND index_name='uk_wallet_request' AND non_unique=0)='template_id,user_id,request_key'
                """, Boolean.class);
        if (!Boolean.TRUE.equals(clean)) {
            throw new IllegalStateException("Direct wallet comparison requires a fresh trial schema");
        }
    }
}
