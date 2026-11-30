package com.mall.order.service;

import com.mall.common.exception.BizException;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.math.BigDecimal;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CouponExperimentServiceTest {

    @Test
    void assignsOnceAndAttributesOnlyObservedMembersWithoutChangingTheDenominator() {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE";
        try (SingleConnectionDataSource data = new SingleConnectionDataSource(url, "sa", "", true)) {
            new ResourceDatabasePopulator(new ClassPathResource("db/migration/V7__coupon_experiment.sql")).execute(data);
            JdbcTemplate db = new JdbcTemplate(data);
            CouponExperimentService experiments = new CouponExperimentService(db);
            UUID id = UUID.randomUUID();
            var policy = new CouponExperimentService.Policy(1001, 5, 7, 7, BigDecimal.ONE, BigDecimal.ZERO);
            assertNull(experiments.assign(501));
            var campaign = experiments.open(id, policy);
            assertEquals(campaign.startedAt().plusHours(5).plusDays(14), campaign.reportAfter());
            assertEquals(id.toString(), experiments.open(id, policy).experimentId());
            assertThrows(BizException.class, () -> experiments.open(UUID.randomUUID(), policy));
            var changed = new CouponExperimentService.Policy(1002, 5, 7, 7, BigDecimal.ONE, BigDecimal.ZERO);
            assertThrows(BizException.class, () -> experiments.open(id, changed));
            Set<Boolean> arms = new HashSet<>();
            for (long user = 501; user <= 564; user++) {
                var first = experiments.assign(user);
                arms.add(first.treatment());
                assertEquals(first, experiments.assign(user));
                if (first.treatment()) {
                    assertEquals("1001", first.templateId());
                } else {
                    assertNull(first.templateId());
                }
            }
            assertEquals(Set.of(true, false), arms);
            experiments.expose(id, 501);
            String firstExposure = db.queryForObject("SELECT exposed_at FROM coupon_experiment_member WHERE user_id = 501", String.class);
            assertNotNull(firstExposure);
            experiments.expose(id, 501);
            experiments.expose(id, 999);
            assertEquals(firstExposure, db.queryForObject("SELECT exposed_at FROM coupon_experiment_member WHERE user_id = 501", String.class));
            assertEquals(1, db.queryForObject("SELECT COUNT(exposed_at) FROM coupon_experiment_member", Integer.class));
            assertEquals(64, db.queryForObject("SELECT COUNT(*) FROM coupon_experiment_member", Integer.class));
            db.update("UPDATE coupon_experiment SET enroll_until = started_at");
            assertNull(experiments.assign(565));
            db.update("UPDATE coupon_experiment SET report_after = started_at");
            assertEquals(changed.templateId(), experiments.open(UUID.randomUUID(), changed).policy().templateId());
        }
    }
}
