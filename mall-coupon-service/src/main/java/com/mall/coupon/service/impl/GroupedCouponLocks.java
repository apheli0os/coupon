package com.mall.coupon.service.impl;

import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockBatchRequest;
import com.mall.common.message.CouponLockBatchResult;
import com.mall.common.message.CouponLockBatchResult.Entry;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingResult;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.CouponSettlementMapper.SettlementKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

final class GroupedCouponLocks {
    private static final String METRIC = "mall.coupon.lock.grouped.";
    private static final BigDecimal MAX_AMOUNT = new BigDecimal("9999999999.99");
    private final DataSource source;
    private final TransactionTemplate local;
    private final CouponSettlementMapper mapper;
    private final IdGenerator ids;
    private final Clock clock;
    private final UserCouponCacheService cache;
    private final boolean enabled;
    private final Counter batches;
    private final Counter rows;
    private final Counter fallbacks;
    private final Timer duration;

    GroupedCouponLocks(DataSource source, TransactionTemplate transactions, ObjectProvider<SqlSessionFactory> sessions,
                       Environment environment, MeterRegistry meters, CouponSettlementMapper mapper, IdGenerator ids,
                       Clock clock, UserCouponCacheService cache) {
        this.source = source;
        this.mapper = mapper;
        this.ids = ids;
        this.clock = clock;
        this.cache = cache;
        enabled = environment.getProperty("mall.coupon.lock.grouped-write", Boolean.class, false)
                && GuardedCouponRedemption.supportsLocalTransactions(source, transactions, sessions, environment);
        local = new TransactionTemplate(Objects.requireNonNull(transactions.getTransactionManager()), transactions);
        local.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        batches = meters.counter(METRIC + "batches");
        rows = meters.counter(METRIC + "rows");
        fallbacks = meters.counter(METRIC + "fallbacks");
        duration = meters.timer(METRIC + "duration");
        meters.gauge(METRIC + "enabled", this, locks -> locks.enabled ? 1 : 0);
    }

    CouponLockBatchResult lock(CouponLockBatchRequest batch) {
        long started = System.nanoTime();
        try {
            if (!enabled || !GuardedCouponRedemption.outsideTransaction(source)) {
                return retry();
            }
            var requests = snapshot(batch);
            if (requests.isEmpty()) {
                return retry();
            }
            var keys = requests.stream().map(r -> new SettlementKey(r.getUserId(), r.getOrderId(), r.getUserCouponId())).toList();
            var committed = Objects.requireNonNull(local.execute(status -> {
                if (!status.isNewTransaction()) {
                    throw new IllegalStateException("Grouped coupon locks require a new transaction");
                }
                CouponBatchJdbc.requireTransaction(source);
                var entries = lockAll(requests, keys);
                if (entries.isEmpty()) {
                    status.setRollbackOnly();
                } else if (status.isRollbackOnly()) {
                    throw new IllegalStateException("Grouped coupon locks marked for rollback");
                }
                return entries;
            }));
            if (committed.isEmpty()) {
                return retry();
            }
            increment(batches, 1);
            increment(rows, committed.size());
            cache.evictUnusedCouponsBatch(keys.stream().map(SettlementKey::userId).toList());
            return CouponLockBatchResult.locked(committed);
        } finally {
            try {
                duration.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static List<CouponLockRequest> snapshot(CouponLockBatchRequest batch) {
        if (batch == null || batch.items() == null || batch.items().size() < 2 || batch.items().size() > CouponLockBatchRequest.MAX_SIZE) {
            return List.of();
        }
        var users = new HashSet<Long>();
        var coupons = new HashSet<Long>();
        var orders = new HashSet<String>();
        var requests = new ArrayList<CouponLockRequest>(batch.items().size());
        for (var item : batch.items()) {
            var request = new CouponLockRequest();
            request.setUserId(item.getUserId());
            request.setOrderId(item.getOrderId());
            request.setUserCouponId(item.getUserCouponId());
            request.setOrderAmount(item.getOrderAmount());
            request.setProductCode(item.getProductCode());
            request.setMerchantId(item.getMerchantId());
            var amount = request.getOrderAmount();
            if (request.getUserId() == null || request.getUserId() <= 0 || !users.add(request.getUserId())
                    || request.getUserCouponId() == null || request.getUserCouponId() <= 0 || !coupons.add(request.getUserCouponId())
                    || !GuardedCouponRedemption.canonicalOrder(request.getOrderId()) || !orders.add(request.getOrderId().toLowerCase(Locale.ROOT))
                    || request.getMerchantId() != null && request.getMerchantId() <= 0
                    || amount == null || amount.signum() <= 0 || amount.compareTo(MAX_AMOUNT) > 0 || amount.stripTrailingZeros().scale() > 2) {
                return List.of();
            }
            requests.add(request);
        }
        return requests;
    }

    private List<Entry> lockAll(List<CouponLockRequest> requests, List<SettlementKey> keys) {
        var wallets = mapper.readGroupWallets(keys);
        int size = requests.size();
        if (wallets.size() != size) {
            return List.of();
        }
        var byId = new HashMap<Long, UserCoupon>();
        for (var coupon : wallets) {
            byId.put(coupon.getId(), coupon);
        }
        var settlements = new ArrayList<CouponSettlement>(size);
        var entries = new ArrayList<Entry>(size);
        var now = LocalDateTime.now(clock);
        for (var request : requests) {
            var coupon = byId.remove(request.getUserCouponId());
            if (coupon == null || !request.getUserId().equals(coupon.getUserId())
                    || coupon.getTemplateId() == null || coupon.getTemplateId() <= 0
                    || !Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(coupon.getStatus())
                    || coupon.getOrderId() != null || coupon.getUseTime() != null
                    || coupon.getExpireTime() == null || !coupon.getExpireTime().isAfter(now)) {
                return List.of();
            }
            CouponPricingResult priced;
            try {
                CouponPricing.requireMerchant(coupon.getMerchantId(), request.getMerchantId());
                priced = CouponPricing.calculate(CouponSettlementServiceImpl.ruleOf(coupon), request.getOrderAmount(), request.getProductCode());
            } catch (BizException ineligible) {
                return List.of();
            }
            var row = CouponSettlementServiceImpl.newSettlement(ids.nextId(), request, request.getOrderId(), coupon, priced, now);
            settlements.add(row);
            var result = CouponSettlementServiceImpl.buildLockResult(coupon, priced.discountAmount(), priced.payAmount());
            entries.add(new Entry(row.getUserId(), row.getOrderId(), row.getUserCouponId(), result));
        }
        settlements.sort(Comparator.comparing(CouponSettlement::getOrderId, String.CASE_INSENSITIVE_ORDER));
        try {
            if (!allRows(mapper.insertGroupLocks(settlements), size)) {
                return List.of();
            }
        } catch (DuplicateKeyException duplicate) {
            return List.of();
        }
        if (!wallets.equals(mapper.lockGroupWallets(keys))) {
            return List.of();
        }
        return allRows(mapper.markGroupLocked(keys, LocalDateTime.now(clock)), size) ? entries : List.of();
    }

    private static boolean allRows(int affected, int expected) {
        if (affected < 0 || affected > expected) {
            throw new IllegalStateException("Invalid coupon lock update count");
        }
        return affected == expected;
    }

    private CouponLockBatchResult retry() {
        increment(fallbacks, 1);
        return CouponLockBatchResult.retryIndividually();
    }

    private static void increment(Counter counter, int amount) {
        try {
            counter.increment(amount);
        } catch (RuntimeException ignored) {
        }
    }
}
