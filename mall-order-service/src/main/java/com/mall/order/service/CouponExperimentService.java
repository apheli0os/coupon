package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Objects;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class CouponExperimentService {

    private final JdbcTemplate db;

    public record Policy(@Positive long templateId, @Min(1) @Max(720) int enrollmentHours,
                         @Min(1) @Max(90) int purchaseDays, @Min(1) @Max(90) int refundDays,
                         @NotNull @PositiveOrZero @Digits(integer = 10, fraction = 2) BigDecimal costPerPurchase,
                         @NotNull @PositiveOrZero @Digits(integer = 10, fraction = 2) BigDecimal costPerOffer) {
    }

    public record Campaign(String experimentId, Policy policy, LocalDateTime startedAt, LocalDateTime enrollUntil,
                           LocalDateTime reportAfter) {
    }

    public record Assignment(String experimentId, boolean treatment, String templateId) {
    }

    private record Allocation(Campaign campaign, String salt) {
    }

    @Transactional
    public Campaign open(UUID id, Policy policy) {
        String current = db.queryForObject("SELECT active_experiment FROM coupon_experiment_slot WHERE slot_id = 1 FOR UPDATE", String.class);
        Allocation previous = allocation(id.toString());
        if (previous != null) {
            if (!samePolicy(policy, previous.campaign().policy())) {
                throw new BizException(ResultCode.PARAM_ERROR, "实验参数发布后不可修改");
            }
            return previous.campaign();
        }
        LocalDateTime now = databaseTime();
        if (current != null && now.isBefore(Objects.requireNonNull(allocation(current)).campaign().reportAfter())) {
            throw new BizException(ResultCode.PARAM_ERROR, "上一轮实验仍在招募或观察期");
        }
        LocalDateTime until = now.plusHours(policy.enrollmentHours());
        LocalDateTime reportAfter = until.plusDays((long) policy.purchaseDays() + policy.refundDays());
        db.update("""
                INSERT INTO coupon_experiment (experiment_id, allocation_salt, template_id, enrollment_hours, purchase_days, refund_days,
                    cost_per_purchase, cost_per_offer, started_at, enroll_until, report_after) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, id.toString(), UUID.randomUUID().toString(), policy.templateId(), policy.enrollmentHours(), policy.purchaseDays(),
                policy.refundDays(), policy.costPerPurchase(), policy.costPerOffer(), now, until, reportAfter);
        db.update("UPDATE coupon_experiment_slot SET active_experiment = ? WHERE slot_id = 1", id.toString());
        return new Campaign(id.toString(), policy, now, until, reportAfter);
    }

    public Assignment assign(long userId) {
        String id = db.queryForObject("SELECT active_experiment FROM coupon_experiment_slot WHERE slot_id = 1", String.class);
        if (id == null) {
            return null;
        }
        Allocation allocation = Objects.requireNonNull(allocation(id));
        Campaign campaign = allocation.campaign();
        LocalDateTime now = databaseTime();
        if (!now.isBefore(campaign.enrollUntil())) {
            return null;
        }
        boolean treatment = treatment(allocation.salt(), userId);
        LocalDateTime purchaseUntil = now.plusDays(campaign.policy().purchaseDays());
        db.update("""
                INSERT INTO coupon_experiment_member (experiment_id, user_id, treatment, assigned_at, enroll_until, purchase_until, refund_until)
                VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE assigned_at = assigned_at
                """, id, userId, treatment, now, campaign.enrollUntil(), purchaseUntil, purchaseUntil.plusDays(campaign.policy().refundDays()));
        boolean assignedTreatment = Boolean.TRUE.equals(db.queryForObject(
                "SELECT treatment FROM coupon_experiment_member WHERE experiment_id = ? AND user_id = ?", Boolean.class, id, userId));
        return new Assignment(id, assignedTreatment, assignedTreatment ? Long.toString(campaign.policy().templateId()) : null);
    }

    public void expose(UUID id, long userId) {
        db.update("""
                UPDATE coupon_experiment_member SET exposed_at = CURRENT_TIMESTAMP(6)
                WHERE experiment_id = ? AND user_id = ? AND exposed_at IS NULL AND CURRENT_TIMESTAMP(6) < enroll_until
                """, id.toString(), userId);
    }

    static boolean treatment(String salt, long userId) {
        try {
            byte[] value = (salt + "/" + userId).getBytes(StandardCharsets.UTF_8);
            return (MessageDigest.getInstance("SHA-256").digest(value)[0] & 1) == 1;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private LocalDateTime databaseTime() {
        return Objects.requireNonNull(db.queryForObject("SELECT CURRENT_TIMESTAMP(6) FROM coupon_experiment_slot WHERE slot_id = 1",
                LocalDateTime.class));
    }

    private Allocation allocation(String id) {
        return db.query("SELECT * FROM coupon_experiment WHERE experiment_id = ?", (rs, i) -> read(rs), id)
                .stream().findFirst().orElse(null);
    }

    private static Allocation read(ResultSet rs) throws SQLException {
        Policy policy = new Policy(rs.getLong("template_id"), rs.getInt("enrollment_hours"), rs.getInt("purchase_days"),
                rs.getInt("refund_days"), rs.getBigDecimal("cost_per_purchase"), rs.getBigDecimal("cost_per_offer"));
        Campaign campaign = new Campaign(rs.getString("experiment_id"), policy, rs.getObject("started_at", LocalDateTime.class),
                rs.getObject("enroll_until", LocalDateTime.class), rs.getObject("report_after", LocalDateTime.class));
        return new Allocation(campaign, rs.getString("allocation_salt"));
    }

    private static boolean samePolicy(Policy left, Policy right) {
        return left.templateId() == right.templateId() && left.enrollmentHours() == right.enrollmentHours()
                && left.purchaseDays() == right.purchaseDays() && left.refundDays() == right.refundDays()
                && left.costPerPurchase().compareTo(right.costPerPurchase()) == 0 && left.costPerOffer().compareTo(right.costPerOffer()) == 0;
    }
}
