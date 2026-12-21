package com.mall.coupon.mapper;

import com.mall.coupon.mapper.CouponIssueMapper.BatchQuota;
import com.mall.coupon.mapper.CouponIssueMapper.Position;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CouponBatchQuotaTest {
    @Test
    void readsAllPendingClaimsAndOnlySelectedBuyersAtTheirLargestOrdinal() throws Exception {
        var dataSource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL", "sa", "");
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            var db = new JdbcTemplate(dataSource);
            statement.execute("CREATE TABLE coupon_claim_issue(template_id BIGINT NOT NULL,"
                    + "user_id BIGINT NOT NULL,user_ordinal BIGINT NOT NULL,delivered_at TIMESTAMP)");
            db.update("INSERT INTO coupon_claim_issue VALUES (17,11,1,NOW()), (17,11,3,NULL), (17,12,2,NOW()),"
                    + "(17,42,4,NULL), (18,11,9,NULL)");
            var config = new Configuration(new Environment("quota", new JdbcTransactionFactory(), dataSource));
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(CouponIssueMapper.class);
            try (var session = new SqlSessionFactoryBuilder().build(config).openSession()) {
                var mapper = session.getMapper(CouponIssueMapper.class);
                var buyers = LongStream.rangeClosed(1, 32).boxed().toList();
                for (var template : List.of(17L, 18L, 19L)) {
                    var expected = new HashSet<BatchQuota>();
                    expected.add(new BatchQuota(null, null, mapper.pending(template)));
                    for (Position item : mapper.positions(template, buyers)) {
                        expected.add(new BatchQuota(item.userId(), item.total(), null));
                    }
                    var rows = mapper.batchQuota(template, buyers);
                    assertEquals(expected.size(), rows.size());
                    assertEquals(expected, new HashSet<>(rows));
                }
                assertEquals(List.of(new BatchQuota(null, null, 2L)), mapper.batchQuota(17L, List.of(55L)));
                assertEquals(List.of(new BatchQuota(null, null, 0L)), mapper.batchQuota(19L, buyers));
            }
        }
    }
}
