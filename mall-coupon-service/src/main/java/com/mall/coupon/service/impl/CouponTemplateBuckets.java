package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper.BucketDelta;
import com.mall.coupon.mapper.CouponTemplateBucketMapper.BucketRow;
import com.mall.coupon.mapper.CouponTemplateMapper;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public final class CouponTemplateBuckets {
    private final CouponTemplateBucketMapper buckets;
    private final CouponTemplateMapper templates;
    private final CouponIssueTransactions transactions;
    private final int bucketCount;
    private final boolean autoRebalance;
    private DistributionSummary singleBucket;
    private DistributionSummary mixedBuckets;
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

    boolean isProvisioned(long templateId) {
        return provisioned.contains(templateId);
    }

    public boolean ensureProvisioned(long templateId) {
        if (!enabled()) {
            return false;
        }
        if (isProvisioned(templateId)) {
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
        List<BucketRow> existing = buckets.listBuckets(templateId);
        if (!existing.isEmpty()) {
            validateLayout(existing);
            long quota = existing.stream().mapToLong(BucketRow::quota).sum();
            long confirmed = existing.stream().mapToLong(BucketRow::confirmed).sum();
            if (quota != current.getTotal() || confirmed != current.getReceived()) {
                throw new IllegalStateException("Coupon bucket totals disagree with the template");
            }
            return true;
        }
        var rows = initialBuckets(templateId, current);
        if (buckets.insertBuckets(rows) != bucketCount) {
            throw new IllegalStateException("Incomplete coupon bucket layout");
        }
        return true;
    }

    private void validateLayout(List<BucketRow> rows) {
        if (rows.size() != bucketCount) {
            throw new IllegalStateException("Coupon bucket count differs from persisted layout");
        }
        for (int i = 0; i < bucketCount; i++) {
            if (rows.get(i).bucketId() != i) {
                throw new IllegalStateException("Incomplete coupon bucket layout");
            }
        }
    }

    private List<BucketRow> initialBuckets(long templateId, CouponTemplate current) {
        int[] issued = new int[bucketCount];
        int[] confirmed = new int[bucketCount];
        long legacy = current.getReceived();
        long remaining = current.getTotal().longValue() - legacy;
        for (var usage : buckets.usage(templateId, bucketCount)) {
            issued[usage.bucketId()] = Math.toIntExact(usage.issued());
            confirmed[usage.bucketId()] = Math.toIntExact(usage.confirmed());
            legacy -= usage.confirmed();
            remaining -= usage.issued() - usage.confirmed();
        }
        if (legacy < 0 || remaining < 0) {
            throw new IllegalStateException("Coupon issuance exceeds the recorded template totals");
        }
        var rows = new ArrayList<BucketRow>(bucketCount);
        for (int b = 0; b < bucketCount; b++) {
            int previous = share(legacy, b);
            int occupied = issued[b] + previous;
            rows.add(new BucketRow(templateId, b, occupied + share(remaining, b), occupied, confirmed[b] + previous));
        }
        return rows;
    }

    private int share(long total, int bucket) {
        return Math.toIntExact(total / bucketCount + (bucket < total % bucketCount ? 1 : 0));
    }

    public void lockForConfirmation(long templateId, Collection<Long> buyers) {
        var ids = buyers.stream().map(this::bucketOf).distinct().sorted().toList();
        if (ids.isEmpty() || !ids.equals(buckets.lockForConfirmation(templateId, ids))) {
            throw new IllegalStateException("Missing confirmation bucket");
        }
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
        if (!enabled() || delta <= 0) {
            return;
        }
        List<BucketRow> existing = buckets.lockAllBuckets(templateId);
        if (existing.isEmpty()) {
            return;
        }
        validateLayout(existing);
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
        var snapshot = buckets.listBuckets(templateId);
        validateLayout(snapshot);
        if (snapshot.stream().noneMatch(row -> row.remaining() > 0)) {
            return 0;
        }
        return transactions.commit(() -> {
            var rows = buckets.lockAllBuckets(templateId);
            validateLayout(rows);
            int available = rows.get(targetBucket).remaining();
            if (available >= needed) {
                return available;
            }
            BucketRow richest = null;
            for (int offset = 1; offset < rows.size(); offset++) {
                var row = rows.get((targetBucket + offset) % rows.size());
                if (row.remaining() > 0 && isBetterDonor(row, richest)) {
                    richest = row;
                }
            }
            if (richest == null) {
                return available;
            }
            int half = richest.remaining() / 2 + richest.remaining() % 2;
            int take = Math.min(richest.remaining(), Math.max(needed - available, half));
            if (buckets.adjustQuota(templateId, richest.bucketId(), -take) != 1
                    || buckets.adjustQuota(templateId, targetBucket, take) != 1) {
                throw new IllegalStateException("Unexpected bucket rebalance update");
            }
            return available + take;
        });
    }

    private static boolean isBetterDonor(BucketRow candidate, BucketRow current) {
        if (current == null || candidate.remaining() > current.remaining()) {
            return true;
        }
        return candidate.remaining() == current.remaining() && candidate.issued() < current.issued();
    }

    public void confirmByUsers(long templateId, Collection<Long> userIds) {
        if (!tryConfirmByUsers(templateId, userIds)) {
            throw new IllegalStateException("Bucket confirmation exceeds issuance");
        }
    }

    @Autowired(required = false)
    void observeConfirmations(MeterRegistry meters) {
        singleBucket = meters.summary("mall.coupon.issue.credit.attempts", "scope", "single");
        mixedBuckets = meters.summary("mall.coupon.issue.credit.attempts", "scope", "mixed");
    }

    private void recordAttempt(int width, int size) {
        var summary = width == 1 ? singleBucket : mixedBuckets;
        if (summary != null) {
            try {
                summary.record(size);
            } catch (RuntimeException ignored) {
                return;
            }
        }
    }

    public boolean tryConfirmByUsers(long templateId, Collection<Long> userIds) {
        if (!enabled() || userIds == null || userIds.isEmpty()) {
            return true;
        }
        int[] counts = new int[bucketCount];
        int records = 0;
        int distinct = 0;
        int lastBucket = -1;
        for (Long userId : userIds) {
            if (userId != null) {
                int bucket = bucketOf(userId);
                if (counts[bucket] == 0) {
                    distinct++;
                    lastBucket = bucket;
                }
                counts[bucket]++;
                records++;
            }
        }
        if (distinct == 0) {
            return true;
        }
        recordAttempt(distinct, records);
        int updated;
        int expected;
        if (distinct == 1) {
            expected = 1;
            updated = buckets.confirmIssued(templateId, lastBucket, counts[lastBucket]);
        } else {
            var deltas = new ArrayList<BucketDelta>(distinct);
            for (int bucket = 0; bucket < bucketCount; bucket++) {
                if (counts[bucket] > 0) {
                    deltas.add(new BucketDelta(bucket, counts[bucket]));
                }
            }
            expected = deltas.size();
            updated = buckets.confirmIssuedBatch(templateId, deltas);
        }
        return updated == expected;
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
