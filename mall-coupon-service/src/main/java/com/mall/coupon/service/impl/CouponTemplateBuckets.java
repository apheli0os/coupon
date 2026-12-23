package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper.BucketRow;
import com.mall.coupon.mapper.CouponTemplateMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

@Component
public final class CouponTemplateBuckets {
    private final CouponTemplateBucketMapper buckets;
    private final CouponTemplateMapper templates;
    private final CouponIssueMapper issues;
    private final CouponIssueTransactions transactions;
    private final int bucketCount;
    private final boolean autoRebalance;
    private final Set<Long> provisioned = ConcurrentHashMap.newKeySet();

    public CouponTemplateBuckets(
            CouponTemplateBucketMapper buckets,
            CouponTemplateMapper templates,
            CouponIssueMapper issues,
            CouponIssueTransactions transactions,
            int bucketCount) {
        this(buckets, templates, issues, transactions, bucketCount, true);
    }

    @Autowired
    public CouponTemplateBuckets(
            CouponTemplateBucketMapper buckets,
            CouponTemplateMapper templates,
            CouponIssueMapper issues,
            CouponIssueTransactions transactions,
            @Value("${mall.coupon.issue.bucket-count:1}") int bucketCount,
            @Value("${mall.coupon.issue.bucket-rebalance-enabled:true}") boolean autoRebalance) {
        if (!isValidBucketCount(bucketCount)) {
            throw new IllegalArgumentException("mall.coupon.issue.bucket-count must be 1, 2, 4, 8, or 16");
        }
        this.buckets = buckets;
        this.templates = templates;
        this.issues = issues;
        this.transactions = transactions;
        this.bucketCount = bucketCount;
        this.autoRebalance = autoRebalance;
    }

    public static boolean isValidBucketCount(int count) {
        return count == 1 || count == 2 || count == 4 || count == 8 || count == 16;
    }

    public int bucketCount() {
        return bucketCount;
    }

    public boolean enabled() {
        return bucketCount > 1;
    }

    public boolean autoRebalanceEnabled() {
        return enabled() && autoRebalance;
    }

    public int bucketOf(long userId) {
        return bucketCount == 1 ? 0 : Math.floorMod(userId, bucketCount);
    }

    public boolean ensureProvisioned(long templateId) {
        if (!enabled()) {
            return false;
        }
        if (provisioned.contains(templateId)) {
            return true;
        }
        boolean ready = Boolean.TRUE.equals(transactions.commit(() -> provisionLocked(templateId)));
        if (ready) {
            provisioned.add(templateId);
        }
        return ready;
    }

    private boolean provisionLocked(long templateId) {
        CouponTemplate current = templates.findForPublish(templateId);
        if (current == null) {
            return false;
        }
        List<BucketRow> existing = buckets.lockAllBuckets(templateId);
        if (!existing.isEmpty()) {
            return existing.size() == bucketCount;
        }
        long occupied = current.getReceived().longValue() + issues.pending(templateId);
        long remaining = Math.max(0L, current.getTotal().longValue() - occupied);
        int base = Math.toIntExact(remaining / bucketCount);
        int rem = Math.toIntExact(remaining % bucketCount);
        var rows = new ArrayList<BucketRow>(bucketCount);
        for (int b = 0; b < bucketCount; b++) {
            int share = base + (b < rem ? 1 : 0);
            rows.add(new BucketRow(templateId, b, share, 0, 0));
        }
        buckets.insertBuckets(rows);
        return true;
    }

    public BucketRow lockBucket(long templateId, int bucketId) {
        return buckets.lockBucket(templateId, bucketId);
    }

    public int reserveQuota(long templateId, int bucketId, int delta) {
        return buckets.reserveQuota(templateId, bucketId, delta);
    }

    public boolean transferQuota(long templateId, int fromBucket, int toBucket, int amount) {
        if (!enabled() || fromBucket == toBucket || amount <= 0
                || fromBucket < 0 || fromBucket >= bucketCount
                || toBucket < 0 || toBucket >= bucketCount) {
            return false;
        }
        return Boolean.TRUE.equals(transactions.commit(() -> {
            int first = Math.min(fromBucket, toBucket);
            int second = Math.max(fromBucket, toBucket);
            BucketRow firstRow = buckets.lockBucket(templateId, first);
            BucketRow secondRow = buckets.lockBucket(templateId, second);
            BucketRow source = fromBucket == first ? firstRow : secondRow;
            BucketRow target = toBucket == first ? firstRow : secondRow;
            if (source == null || target == null || source.remaining() < amount) {
                return false;
            }
            if (buckets.adjustQuota(templateId, fromBucket, -amount) != 1
                    || buckets.adjustQuota(templateId, toBucket, amount) != 1) {
                throw new IllegalStateException("Unexpected bucket quota transfer update");
            }
            return true;
        }));
    }

    public void distributeIncrease(long templateId, int delta) {
        if (delta <= 0) {
            return;
        }
        List<BucketRow> existing = buckets.lockAllBuckets(templateId);
        if (existing.isEmpty()) {
            return;
        }
        int count = existing.size();
        int base = delta / count;
        int rem = delta % count;
        for (int i = 0; i < count; i++) {
            int add = base + (i < rem ? 1 : 0);
            if (add > 0 && buckets.adjustQuota(templateId, existing.get(i).bucketId(), add) != 1) {
                throw new IllegalStateException("Unexpected bucket stock increase update");
            }
        }
    }

    public int borrowForBucket(long templateId, int targetBucket, int needed) {
        if (!autoRebalanceEnabled() || needed <= 0 || targetBucket < 0 || targetBucket >= bucketCount) {
            return 0;
        }
        for (int attempt = 0; attempt < bucketCount; attempt++) {
            List<BucketRow> snapshot = buckets.listBuckets(templateId);
            BucketRow richest = null;
            for (BucketRow row : snapshot) {
                if (row.bucketId() != targetBucket && row.remaining() > 0
                        && (richest == null || row.remaining() > richest.remaining())) {
                    richest = row;
                }
            }
            if (richest == null) {
                return 0;
            }
            int half = (richest.remaining() + 1) / 2;
            int take = Math.min(richest.remaining(), Math.max(needed, half));
            if (transferQuota(templateId, richest.bucketId(), targetBucket, take)) {
                return take;
            }
        }
        return 0;
    }

    public void confirmByUsers(long templateId, Collection<Long> userIds) {
        if (!enabled() || userIds == null || userIds.isEmpty()) {
            return;
        }
        var perBucket = new TreeMap<Integer, Integer>();
        for (Long userId : userIds) {
            if (userId != null) {
                perBucket.merge(bucketOf(userId), 1, Integer::sum);
            }
        }
        for (var entry : perBucket.entrySet()) {
            int bucketId = entry.getKey();
            int delta = entry.getValue();
            if (delta > 0 && buckets.confirmIssued(templateId, bucketId, delta) == 0) {
                buckets.confirmUpToIssued(templateId, bucketId, delta);
            }
        }
    }

    public List<BucketRow> listBuckets(long templateId) {
        return buckets.listBuckets(templateId);
    }

    public long sumQuota(long templateId) {
        return buckets.sumQuota(templateId);
    }

    public long sumIssued(long templateId) {
        return buckets.sumIssued(templateId);
    }

    public long sumConfirmed(long templateId) {
        return buckets.sumConfirmed(templateId);
    }
}
