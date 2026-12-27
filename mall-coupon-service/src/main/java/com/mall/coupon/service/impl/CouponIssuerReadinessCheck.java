package com.mall.coupon.service.impl;

import com.mall.common.constants.RedisKey;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.readiness-claim-id")
final class CouponIssuerReadinessCheck implements SmartInitializingSingleton {
    private final long claimId;
    private final CouponIssueMapper issues;
    private final CouponTemplateMapper templates;
    private final CouponIssueSnapshot snapshots;
    private final CouponIssueWallet wallet;
    private final StringRedisTemplate redis;
    private final MeterRegistry metrics;

    CouponIssuerReadinessCheck(@Value("${mall.coupon.issue.readiness-claim-id}") long claimId, CouponIssueMapper issues,
                               CouponTemplateMapper templates, CouponIssueSnapshot snapshots, CouponIssueWallet wallet,
                               StringRedisTemplate redis, MeterRegistry metrics) {
        if (claimId <= 0) {
            throw new IllegalArgumentException("A dedicated confirmed issuance is required for the readiness check");
        }
        this.claimId = claimId;
        this.issues = issues;
        this.templates = templates;
        this.snapshots = snapshots;
        this.wallet = wallet;
        this.redis = redis;
        this.metrics = metrics;
    }

    @Override
    public void afterSingletonsInstantiated() {
        long start = System.nanoTime();
        var rows = issues.entries(List.of(claimId));
        if (rows.size() != 1) {
            throw new IllegalStateException("Readiness receipt is missing or ambiguous");
        }
        CouponIssue entry = rows.get(0);
        long template = entry.templateId();
        long buyer = entry.userId();
        String key = entry.requestKey();
        if (entry.claimId() != claimId || !entry.delivered() || key == null || key.isBlank() || key.startsWith("!")
                || entry.userOrdinal() < 1 || !entry.equals(issues.request(template, buyer, key))) {
            throw new IllegalStateException("Readiness receipt is not confirmed");
        }
        var message = snapshots.decode(entry);
        var saved = wallet.existing(List.of(message));
        CouponIssueSnapshot.verify(message, saved.get(claimId));
        var current = templates.selectById(template);
        var counts = wallet.counts(template, List.of(buyer));
        if (saved.size() != 1 || current == null || !Objects.equals(current.getId(), template)
                || counts.getOrDefault(buyer, 0L) < entry.userOrdinal()) {
            throw new IllegalStateException("Readiness wallet does not match the template");
        }
        String value = redis.<String, String>opsForHash().get(RedisKey.couponClaimHash(template), Long.toString(buyer));
        if (!Long.toString(counts.get(buyer)).equals(value)) {
            throw new IllegalStateException("Readiness projection does not match the wallet");
        }
        metrics.timer("mall.coupon.issue.startup.check").record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }
}
