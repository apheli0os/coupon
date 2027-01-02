package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.RefundCouponBinding;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingResult;
import com.mall.common.pricing.CouponPricingRule;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.exception.RefundOrderConflict;
import com.mall.coupon.domain.model.CouponLockPrefetch;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.CouponSettlementMapper.SettlementKey;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponSettlementService;
import com.mall.coupon.service.impl.CouponLockMetrics.Outcome;
import com.mall.coupon.service.impl.CouponLockMetrics.Path;
import com.mall.coupon.service.impl.CouponLockMetrics.Result;
import com.mall.coupon.service.impl.CouponLockMetrics.Stage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
public final class CouponSettlementServiceImpl implements CouponSettlementService {

    private static final long LOCK_TIMEOUT_MINUTES = 20L;
    private static final int SWEEP_BATCH_SIZE = 100;
    private static final int SWEEP_MAX_BATCHES = 20;

    private final CouponSettlementMapper settlementMapper;
    private final UserCouponMapper userCouponMapper;
    private final IdGenerator idGenerator;
    private final TransactionTemplate transactionTemplate;
    private final TransactionTemplate expirationTransaction;
    private final Clock couponClock;
    private final OrderFeignClient orderFeignClient;
    private final UserCouponCacheService userCouponCacheService;
    private final DataSource dataSource;
    private final CouponLockMetrics lockMetrics;
    private final boolean combinedPrefetchEnabled;
    private final Counter directInserts;
    private volatile boolean directInsert;
    private volatile GuardedCouponRedemption guardedRedemption;
    private SweepCursor nextSweep;

    @Autowired
    void configureRedemption(GuardedCouponRedemption redemption) {
        guardedRedemption = redemption.supports(dataSource, transactionTemplate) ? redemption : null;
    }

    @Autowired
    void configureDirectInsert(Environment environment) {
        directInsert = environment.getProperty("mall.coupon.lock.direct-insert", Boolean.class, false);
    }

    private record SweepCursor(LocalDateTime deadline, LocalDateTime afterTime, Long afterId) { }

    private static final class TxTrace {
        private final boolean joinedOuter;
        private final long txStart;
        private Result txResult = Result.ERROR;
        private long txNanos;
        private boolean txError;
        private boolean insertRecorded;
        private Result insertResult;
        private long insertNanos;
        private boolean casRecorded;
        private Result casResult;
        private long casNanos;

        private TxTrace(boolean joinedOuter, long txStart) {
            this.joinedOuter = joinedOuter;
            this.txStart = txStart;
        }

        private void recordInsert(Result result, long nanos) {
            this.insertRecorded = true;
            this.insertResult = result;
            this.insertNanos = nanos;
        }

        private void recordCas(Result result, long nanos) {
            this.casRecorded = true;
            this.casResult = result;
            this.casNanos = nanos;
        }
    }

    @Autowired
    public CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<MeterRegistry> meterRegistryProvider,
            @Value("${mall.coupon.lock.combined-prefetch:false}") boolean combinedPrefetchEnabled) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, Clock.systemDefaultZone(),
                dataSourceProvider == null ? null : dataSourceProvider.getIfAvailable(),
                resolveMeterRegistry(meterRegistryProvider),
                combinedPrefetchEnabled);
    }

    public CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<MeterRegistry> meterRegistryProvider) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, dataSourceProvider, meterRegistryProvider, false);
    }

    public CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, Clock.systemDefaultZone(), null, null, false);
    }

    public CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            MeterRegistry meterRegistry) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, Clock.systemDefaultZone(), null, meterRegistry, false);
    }

    CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            Clock couponClock) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, couponClock, null, null, false);
    }

    CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            Clock couponClock,
            MeterRegistry meterRegistry) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, couponClock, null, meterRegistry, false);
    }

    CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            Clock couponClock,
            MeterRegistry meterRegistry,
            boolean combinedPrefetchEnabled) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient,
                userCouponCacheService, couponClock, null, meterRegistry, combinedPrefetchEnabled);
    }

    private CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            Clock couponClock,
            DataSource dataSource,
            MeterRegistry meterRegistry,
            boolean combinedPrefetchEnabled) {
        this.settlementMapper = settlementMapper;
        this.userCouponMapper = userCouponMapper;
        this.idGenerator = idGenerator;
        this.transactionTemplate = transactionTemplate;
        this.orderFeignClient = orderFeignClient;
        this.userCouponCacheService = userCouponCacheService;
        this.couponClock = couponClock;
        this.dataSource = dataSource;
        this.lockMetrics = CouponLockMetrics.of(meterRegistry, combinedPrefetchEnabled);
        this.combinedPrefetchEnabled = combinedPrefetchEnabled;
        this.directInserts = registerDirectInsertMetrics(meterRegistry);
        expirationTransaction = new TransactionTemplate(
                Objects.requireNonNull(transactionTemplate.getTransactionManager()), transactionTemplate);
        expirationTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    private Counter registerDirectInsertMetrics(MeterRegistry meterRegistry) {
        if (meterRegistry == null) {
            return null;
        }
        try {
            meterRegistry.gauge("mall.coupon.lock.direct_insert", this, service -> service.directInsert ? 1.0 : 0.0);
        } catch (RuntimeException ignored) {
            return null;
        }
        try {
            return meterRegistry.counter("mall.coupon.lock.direct_inserts");
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private void recordDirectInsert() {
        if (directInserts == null) {
            return;
        }
        try {
            directInserts.increment();
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private static MeterRegistry resolveMeterRegistry(ObjectProvider<MeterRegistry> meterRegistryProvider) {
        if (meterRegistryProvider == null) {
            return null;
        }
        try {
            return meterRegistryProvider.getIfAvailable();
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    @Override
    public CouponLockResult lockCoupon(CouponLockRequest request) {
        long totalStart = lockMetrics.start();
        boolean totalRecorded = false;
        try {
            if (request == null
                    || request.getUserId() == null
                    || !StringUtils.hasText(request.getOrderId())
                    || request.getUserCouponId() == null
                    || request.getOrderAmount() == null) {
                totalRecorded = true;
                lockMetrics.recordTotal(Path.REJECTED, Outcome.INVALID_INPUT, totalStart);
                throw new BizException(ResultCode.PARAM_ERROR, "锁券请求参数不完整");
            }
            String orderId = request.getOrderId().trim();
            UserCoupon coupon = null;
            if (combinedPrefetchEnabled) {
                CouponLockPrefetch prefetch = loadCombinedPrefetch(request, orderId);
                if (prefetch != null && prefetch.hasCompleteSettlement()) {
                    UserCoupon loadedCoupon = prefetch.matchesCoupon(request.getUserId(), request.getUserCouponId())
                            ? prefetch.toCoupon()
                            : null;
                    CouponLockResult replayed = replayLock(prefetch.toSettlement(), request, orderId, loadedCoupon);
                    totalRecorded = true;
                    lockMetrics.recordTotal(Path.REPLAY, Outcome.REPLAYED, totalStart);
                    return replayed;
                }
                if (prefetch != null
                        && !prefetch.hasSettlement()
                        && prefetch.matchesCoupon(request.getUserId(), request.getUserCouponId())) {
                    coupon = prefetch.toCoupon();
                }
            }
            if (coupon == null) {
                CouponSettlement existed = findLock(request, orderId, Stage.LOOKUP_EXISTING);
                if (existed != null) {
                    CouponLockResult replayed = replayLock(existed, request, orderId, null);
                    totalRecorded = true;
                    lockMetrics.recordTotal(Path.REPLAY, Outcome.REPLAYED, totalStart);
                    return replayed;
                }
                coupon = loadOwnedCoupon(request.getUserCouponId(), request.getUserId());
            }
            CouponPricing.requireMerchant(coupon.getMerchantId(), request.getMerchantId());
            int couponStatus = coupon.getStatus() == null ? -1 : coupon.getStatus();
            rejectExpiredCoupon(coupon);
            if (couponStatus == CouponEnums.COUPON_LOCKED) {
                throw new BizException(ResultCode.COUPON_LOCKED);
            }
            if (couponStatus != CouponEnums.COUPON_UNUSED) {
                throw new BizException(ResultCode.COUPON_ALREADY_USED);
            }

            CouponPricingResult priced = CouponPricing.calculate(
                    ruleOf(coupon), request.getOrderAmount(), request.getProductCode());

            LocalDateTime now = LocalDateTime.now();
            CouponSettlement settlement = new CouponSettlement();
            settlement.setId(idGenerator.nextId());
            settlement.setUserId(request.getUserId());
            settlement.setOrderId(orderId);
            settlement.setUserCouponId(coupon.getId());
            settlement.setTemplateId(coupon.getTemplateId());
            settlement.setIssuerMerchantId(coupon.getMerchantId());
            settlement.setOrderMerchantId(request.getMerchantId());
            settlement.setStatus(CouponEnums.SETTLEMENT_LOCKED);
            settlement.setOrderAmount(request.getOrderAmount().setScale(2, RoundingMode.HALF_UP));
            settlement.setDiscountAmount(priced.discountAmount());
            settlement.setPayAmount(priced.payAmount());
            settlement.setLockTime(now);
            settlement.setCreateTime(now);
            settlement.setUpdateTime(now);

            boolean locked = false;
            boolean duplicateKey = false;
            boolean[] usedDirectInsert = new boolean[1];
            final UserCoupon targetCoupon = coupon;
            TxTrace trace = new TxTrace(TransactionSynchronizationManager.isActualTransactionActive(), lockMetrics.start());
            try {
                locked = Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
                    long insertStart = lockMetrics.start();
                    try {
                        if (directInsert) {
                            if (settlementMapper.insertLocked(settlement) != 1) {
                                throw new IllegalStateException("Unexpected coupon settlement insert count");
                            }
                            usedDirectInsert[0] = true;
                        } else {
                            settlementMapper.insert(settlement);
                        }
                        trace.recordInsert(Result.OK, lockMetrics.elapsed(insertStart));
                    } catch (DuplicateKeyException dup) {
                        trace.recordInsert(Result.DUPLICATE_KEY, lockMetrics.elapsed(insertStart));
                        throw dup;
                    } catch (RuntimeException | Error err) {
                        trace.recordInsert(Result.ERROR, lockMetrics.elapsed(insertStart));
                        throw err;
                    }
                    long casStart = lockMetrics.start();
                    try {
                        int updated = userCouponMapper.lockCoupon(
                                targetCoupon.getId(), request.getUserId(), orderId, LocalDateTime.now(couponClock));
                        long casElapsed = lockMetrics.elapsed(casStart);
                        if (updated == 1) {
                            trace.recordCas(Result.OK, casElapsed);
                            return true;
                        }
                        trace.recordCas(Result.MISS, casElapsed);
                        tx.setRollbackOnly();
                        return false;
                    } catch (RuntimeException | Error err) {
                        trace.recordCas(Result.ERROR, lockMetrics.elapsed(casStart));
                        throw err;
                    }
                }));
                trace.txResult = locked ? Result.OK : Result.MISS;
            } catch (DuplicateKeyException dup) {
                trace.txResult = Result.DUPLICATE_KEY;
                duplicateKey = true;
            } catch (RuntimeException | Error txError) {
                trace.txResult = Result.ERROR;
                trace.txError = true;
                throw txError;
            } finally {
                trace.txNanos = lockMetrics.elapsed(trace.txStart);
                publishTxTiming(trace);
                if (trace.txError) {
                    totalRecorded = true;
                    lockMetrics.recordTotal(Path.ERROR, Outcome.TX_ERROR, totalStart);
                }
            }
            if (duplicateKey) {
                CouponLockResult replayed = replayLock(findLock(request, orderId, Stage.CONCURRENT_RECHECK), request, orderId, coupon);
                totalRecorded = true;
                lockMetrics.recordTotal(Path.RACE, Outcome.RACE_REPLAYED, totalStart);
                return replayed;
            }
            if (!locked) {
                CouponSettlement concurrent = findLock(request, orderId, Stage.CONCURRENT_RECHECK);
                if (concurrent != null && !settlement.getId().equals(concurrent.getId())) {
                    CouponLockResult replayed = replayLock(concurrent, request, orderId, coupon);
                    totalRecorded = true;
                    lockMetrics.recordTotal(Path.RACE, Outcome.RACE_REPLAYED, totalStart);
                    return replayed;
                }
                UserCoupon latest = loadConcurrentCoupon(request);
                if (latest != null) {
                    CouponPricing.requireMerchant(latest.getMerchantId(), request.getMerchantId());
                    rejectExpiredCoupon(latest);
                }
                throw new BizException(ResultCode.COUPON_LOCKED);
            }

            CouponLockResult result = buildLockResult(coupon, priced.discountAmount(), priced.payAmount());
            onLockCommitted(settlement, usedDirectInsert[0]);
            totalRecorded = true;
            lockMetrics.recordTotal(Path.LOCK, Outcome.LOCKED, totalStart);
            return result;
        } catch (BizException ex) {
            if (!totalRecorded) {
                lockMetrics.recordTotal(Path.REJECTED, CouponLockMetrics.outcomeFor(ex), totalStart);
            }
            throw ex;
        } catch (RuntimeException | Error ex) {
            if (!totalRecorded) {
                lockMetrics.recordTotal(Path.ERROR, Outcome.SYSTEM_ERROR, totalStart);
            }
            throw ex;
        }
    }

    private void rejectExpiredCoupon(UserCoupon coupon) {
        if (coupon.isDeadlineReached() || Integer.valueOf(CouponEnums.COUPON_EXPIRED).equals(coupon.getStatus())) {
            if (Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(coupon.getStatus())) {
                expireAfterTransaction(coupon.getId(), coupon.getUserId());
            }
            throw new BizException(ResultCode.COUPON_EXPIRED);
        }
    }

    private void expireAfterTransaction(Long couponId, Long userId) {
        if (hasTransactionSynchronization()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCompletion(int status) {
                    persistExpiration(couponId, userId);
                }
            });
        } else {
            persistExpiration(couponId, userId);
        }
    }

    private void persistExpiration(Long couponId, Long userId) {
        long start = lockMetrics.start();
        try {
            Integer updated = expirationTransaction.execute(
                    tx -> userCouponMapper.expireUnusedCoupon(couponId, userId, LocalDateTime.now(couponClock)));
            if (updated != null && updated > 0) {
                userCouponCacheService.evictUnusedCoupons(userId);
                lockMetrics.recordStage(Stage.EXPIRE_TOUCH, Result.OK, start);
            } else {
                lockMetrics.recordStage(Stage.EXPIRE_TOUCH, Result.MISS, start);
            }
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.EXPIRE_TOUCH, Result.ERROR, start);
            throw ex;
        }
    }

    private void onLockCommitted(CouponSettlement settlement, boolean usedDirectInsert) {
        Runnable committed = () -> {
            if (usedDirectInsert) {
                recordDirectInsert();
            }
            log.info("优惠券锁券成功 userId={} couponId={} orderId={} discount={} pay={}",
                    settlement.getUserId(), settlement.getUserCouponId(), settlement.getOrderId(),
                    settlement.getDiscountAmount(), settlement.getPayAmount());
            long evictStart = lockMetrics.start();
            try {
                userCouponCacheService.evictUnusedCoupons(settlement.getUserId());
                lockMetrics.recordStage(Stage.POST_COMMIT_EVICT, Result.OK, evictStart);
            } catch (RuntimeException | Error ex) {
                lockMetrics.recordStage(Stage.POST_COMMIT_EVICT, Result.ERROR, evictStart);
                throw ex;
            }
        };
        if (hasTransactionSynchronization()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    committed.run();
                }
            });
        } else {
            committed.run();
        }
    }

    private void publishTxTiming(TxTrace trace) {
        Runnable publish = () -> lockMetrics.recordTxTiming(
                trace.joinedOuter, trace.txResult, trace.txNanos,
                trace.insertRecorded, trace.insertResult, trace.insertNanos,
                trace.casRecorded, trace.casResult, trace.casNanos);
        if (trace.joinedOuter && hasTransactionSynchronization()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCompletion(int status) {
                    publish.run();
                }
            });
        } else {
            publish.run();
        }
    }

    private CouponLockPrefetch loadCombinedPrefetch(CouponLockRequest request, String orderId) {
        long start = lockMetrics.start();
        try {
            CouponLockPrefetch prefetch = settlementMapper.selectLockPrefetch(
                    request.getUserId(), orderId, request.getUserCouponId(), LocalDateTime.now(couponClock));
            boolean usable = prefetch != null
                    && prefetch.matchesCoupon(request.getUserId(), request.getUserCouponId())
                    && (!prefetch.hasSettlement() || prefetch.hasCompleteSettlement());
            lockMetrics.recordStage(Stage.COMBINED_PREFETCH, usable ? Result.HIT : Result.MISS, start);
            return prefetch;
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.COMBINED_PREFETCH, Result.ERROR, start);
            throw ex;
        }
    }

    private boolean hasTransactionSynchronization() {
        return TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive();
    }

    private CouponSettlement findLock(CouponLockRequest request, String orderId, Stage stage) {
        long start = lockMetrics.start();
        try {
            CouponSettlement found = settlementMapper.selectByOrderAndCoupon(
                    request.getUserId(), orderId, request.getUserCouponId());
            lockMetrics.recordStage(stage, found != null ? Result.HIT : Result.MISS, start);
            return found;
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(stage, Result.ERROR, start);
            throw ex;
        }
    }

    private UserCoupon loadConcurrentCoupon(CouponLockRequest request) {
        long start = lockMetrics.start();
        try {
            UserCoupon latest = userCouponMapper.selectForLock(
                    request.getUserCouponId(), request.getUserId(), LocalDateTime.now(couponClock));
            lockMetrics.recordStage(Stage.CONCURRENT_RECHECK, latest != null ? Result.HIT : Result.MISS, start);
            return latest;
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.CONCURRENT_RECHECK, Result.ERROR, start);
            throw ex;
        }
    }

    @Override
    public void settleByOrder(String orderId, Long userId, Long couponId) {
        if (!StringUtils.hasText(orderId) || couponId == null) {
            return;
        }
        transitionLockedSettlement(userId, orderId.trim(), couponId, CouponEnums.SETTLEMENT_SETTLED, true);
    }

    @Override
    public void settleBatchByOrders(List<OrderPaidMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        boolean exact = guardedRedemption != null && guardedRedemption.available();
        if (exact) {
            var owners = guardedRedemption.redeem(messages);
            if (!owners.isEmpty()) {
                userCouponCacheService.evictUnusedCouponsBatch(owners);
                return;
            }
        }
        var keyed = new LinkedHashMap<SettlementKey, OrderPaidMessage>();
        var unkeyed = new ArrayList<OrderPaidMessage>();
        for (OrderPaidMessage msg : messages) {
            if (msg == null || !StringUtils.hasText(msg.getOrderId()) || msg.getCouponId() == null) {
                continue;
            }
            if (msg.getUserId() == null) {
                unkeyed.add(msg);
            } else {
                keyed.putIfAbsent(new SettlementKey(msg.getUserId(), msg.getOrderId().trim(), msg.getCouponId()), msg);
            }
        }
        RuntimeException firstFailure = null;
        for (OrderPaidMessage msg : unkeyed) {
            try {
                settleByOrder(msg.getOrderId(), null, msg.getCouponId());
            } catch (RuntimeException failure) {
                firstFailure = recordFailure(firstFailure, failure);
            }
        }
        if (keyed.isEmpty()) {
            if (firstFailure != null) {
                throw firstFailure;
            }
            return;
        }
        if (keyed.size() == 1) {
            var only = keyed.keySet().iterator().next();
            try {
                settleKey(only, exact);
            } catch (RuntimeException failure) {
                firstFailure = recordFailure(firstFailure, failure);
            }
            if (firstFailure != null) {
                throw firstFailure;
            }
            return;
        }
        var routes = dataSource == null ? null : CouponExpirationRoutes.forDataSource(dataSource);
        var groups = new LinkedHashMap<Object, List<SettlementKey>>();
        for (var key : keyed.keySet()) {
            Object shard = routes == null ? 0 : routes.apply(key.userId());
            groups.computeIfAbsent(shard, ignored -> new ArrayList<>()).add(key);
        }
        for (var group : groups.values()) {
            try {
                if (group.size() == 1) {
                    var only = group.get(0);
                    settleKey(only, exact);
                } else {
                    settleShardGroup(group, exact);
                }
            } catch (RuntimeException failure) {
                firstFailure = recordFailure(firstFailure, failure);
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private void settleKey(SettlementKey key, boolean exact) {
        transitionLockedSettlement(key.userId(), key.orderId(), key.couponId(), CouponEnums.SETTLEMENT_SETTLED, true, exact);
    }

    private void settleShardGroup(List<SettlementKey> keys, boolean exact) {
        Set<SettlementKey> expected = exact ? Set.copyOf(keys) : Set.of();
        List<Long> evictUsers = null;
        boolean split = false;
        try {
            evictUsers = transactionTemplate.execute(tx -> {
                var users = keys.stream().map(SettlementKey::userId).distinct().toList();
                var found = settlementMapper.selectByOrdersAndCoupons(users, keys);
                var byKey = new LinkedHashMap<SettlementKey, CouponSettlement>();
                for (CouponSettlement row : found) {
                    if (row.getUserId() != null && row.getOrderId() != null && row.getUserCouponId() != null) {
                        var identity = new SettlementKey(row.getUserId(), row.getOrderId(), row.getUserCouponId());
                        if (exact && !expected.contains(identity)) {
                            throw new DataIntegrityViolationException("Unexpected settlement identity");
                        }
                        byKey.putIfAbsent(identity, row);
                    }
                }
                var locked = new ArrayList<CouponSettlement>();
                var toEvict = new LinkedHashSet<Long>();
                for (var key : keys) {
                    var settlement = byKey.get(key);
                    if (settlement == null) {
                        if (!exact) {
                            toEvict.add(key.userId());
                        }
                        continue;
                    }
                    if (Integer.valueOf(CouponEnums.SETTLEMENT_REFUNDED).equals(settlement.getStatus())) {
                        continue;
                    }
                    if (Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(settlement.getStatus())) {
                        locked.add(settlement);
                    }
                    toEvict.add(settlement.getUserId());
                }
                if (!locked.isEmpty()) {
                    var lockedUsers = locked.stream().map(CouponSettlement::getUserId).distinct().toList();
                    if (settlementMapper.advanceBatchToSettled(lockedUsers, locked) != locked.size()
                            || settleWalletGroup(lockedUsers, locked, exact) != locked.size()) {
                        tx.setRollbackOnly();
                        return null;
                    }
                }
                return List.copyOf(toEvict);
            });
            if (evictUsers == null) {
                split = true;
            }
        } catch (DataIntegrityViolationException conflict) {
            split = true;
        }
        if (split) {
            RuntimeException firstFailure = null;
            for (var key : keys) {
                try {
                    settleKey(key, exact);
                } catch (RuntimeException failure) {
                    firstFailure = recordFailure(firstFailure, failure);
                    if (!isDeterministicSettlementConflict(failure)) {
                        throw firstFailure;
                    }
                }
            }
            if (firstFailure != null) {
                throw firstFailure;
            }
            return;
        }
        if (!evictUsers.isEmpty()) {
            userCouponCacheService.evictUnusedCouponsBatch(evictUsers);
        }
    }

    private int settleWalletGroup(List<Long> users, List<CouponSettlement> locked, boolean exact) {
        if (!exact) {
            return userCouponMapper.settleLockedCouponBatch(users, locked);
        }
        return guardedRedemption.settleWallet(locked.stream()
                .map(row -> new SettlementKey(row.getUserId(), row.getOrderId(), row.getUserCouponId())).toList());
    }

    private static boolean isDeterministicSettlementConflict(RuntimeException failure) {
        if (failure instanceof DataIntegrityViolationException || failure instanceof IllegalStateException) {
            return true;
        }
        return failure instanceof BizException biz && biz.getCode() != ResultCode.SYSTEM_ERROR.getCode();
    }

    private static RuntimeException recordFailure(RuntimeException firstFailure, RuntimeException current) {
        if (firstFailure == null) {
            return current;
        }
        if (firstFailure != current) {
            firstFailure.addSuppressed(current);
        }
        return firstFailure;
    }

    @Override
    public void unlockCoupon(CouponUnlockRequest request) {
        if (request == null
                || request.getUserId() == null
                || !StringUtils.hasText(request.getOrderId())
                || request.getUserCouponId() == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "解锁请求参数不完整");
        }
        releaseSettlementByOrderAndCoupon(
                request.getUserId(), request.getOrderId().trim(), request.getUserCouponId());
    }

    @Override
    public void unlockOrRefundByOrder(String orderId, Long userId) {
        if (!StringUtils.hasText(orderId)) {
            return;
        }
        String normalizedOrderId = orderId.trim();
        List<CouponSettlement> locked = userId != null
                ? settlementMapper.selectLockedByOrderAndUser(userId, normalizedOrderId)
                : settlementMapper.selectLockedByOrderId(normalizedOrderId);
        if (locked.isEmpty() && userCouponMapper.usedOwners(userId, normalizedOrderId).isEmpty()) {
            return;
        }
        var response = orderFeignClient.getOrder(normalizedOrderId, userId);
        if (response == null || !response.isSuccess()) {
            throw new IllegalStateException("Unable to verify cancellation");
        }
        var order = response.getData();
        if (order == null || !normalizedOrderId.equals(order.getOrderId())
                || order.getUserId() == null || order.getUserId() <= 0
                || userId != null && !userId.equals(order.getUserId())
                || !Integer.valueOf(2).equals(order.getStatus())) {
            return;
        }
        long owner = order.getUserId();
        for (CouponSettlement settlement : locked) {
            if (Objects.equals(owner, settlement.getUserId()) && normalizedOrderId.equals(settlement.getOrderId())) {
                releaseSettlementByOrderAndCoupon(owner, normalizedOrderId, settlement.getUserCouponId());
            }
        }
        if (locked.isEmpty()) {
            releaseLegacyCancellation(owner, normalizedOrderId, order.getCouponId());
        }
    }

    private void releaseLegacyCancellation(long userId, String orderId, Long couponId) {
        boolean released = Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
            if (!settlementMapper.lockForRefund(userId, orderId).isEmpty()) {
                return false;
            }
            var wallets = userCouponMapper.lockWalletsForRefund(userId, orderId, null);
            if (wallets.size() != 1) {
                return false;
            }
            var wallet = wallets.get(0);
            if (!orderId.equals(wallet.getOrderId()) || !Objects.equals(userId, wallet.getUserId())
                    || !Integer.valueOf(CouponEnums.COUPON_USED).equals(wallet.getStatus())
                    || couponId != null && !couponId.equals(wallet.getId())) {
                return false;
            }
            return userCouponMapper.releaseCoupon(wallet.getId(), userId, orderId) == 1;
        }));
        if (released) {
            userCouponCacheService.evictUnusedCoupons(userId);
        }
    }

    @Override
    public void refundPaidOrder(long userId, String orderId, String refundId, RefundCouponBinding binding) {
        Objects.requireNonNull(binding);
        transactionTemplate.executeWithoutResult(tx -> returnOriginalCoupon(userId, orderId, refundId, binding));
        userCouponCacheService.evictRefundWallet(userId);
    }

    private void returnOriginalCoupon(long userId, String orderId, String refundId, RefundCouponBinding binding) {
        var active = settlementMapper.lockForRefund(userId, orderId).stream()
                .filter(row -> !Integer.valueOf(CouponEnums.SETTLEMENT_CANCELLED).equals(row.getStatus()))
                .toList();
        boolean matches = switch (binding.kind()) {
            case BOUND -> active.size() == 1
                    && Long.valueOf(((RefundCouponBinding.Bound) binding).couponId()).equals(active.get(0).getUserCouponId());
            case UNBOUND -> active.isEmpty();
            case UNSPECIFIED -> active.size() <= 1;
        };
        if (!matches) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
        if (active.isEmpty()) {
            if (!userCouponMapper.lockWalletsForRefund(userId, orderId, null).isEmpty()) {
                throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
            }
            return;
        }
        var original = active.get(0);
        if (!orderId.equals(original.getOrderId())) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
        Long issuer = original.getIssuerMerchantId();
        if (issuer != null && !issuer.equals(original.getOrderMerchantId())) {
            throw new RefundOrderConflict(ResultCode.COUPON_MERCHANT_MISMATCH);
        }
        var wallets = userCouponMapper.lockWalletsForRefund(userId, orderId, original.getUserCouponId());
        if (wallets.size() != 1) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
        var wallet = wallets.get(0);
        if (!original.getUserCouponId().equals(wallet.getId()) || !Objects.equals(issuer, wallet.getMerchantId())) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
        if (Integer.valueOf(CouponEnums.SETTLEMENT_REFUNDED).equals(original.getStatus())) {
            if (!Objects.equals(refundId, original.getRefundId()) || !releasedFromOrder(wallet, orderId)) {
                throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
            }
            return;
        }
        boolean locked = Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(original.getStatus())
                && Integer.valueOf(CouponEnums.COUPON_LOCKED).equals(wallet.getStatus());
        boolean used = Integer.valueOf(CouponEnums.SETTLEMENT_SETTLED).equals(original.getStatus())
                && Integer.valueOf(CouponEnums.COUPON_USED).equals(wallet.getStatus());
        boolean refundable = locked || used;
        if (!refundable || original.getRefundId() != null || !orderId.equals(wallet.getOrderId())
                || settlementMapper.refund(original.getId(), userId, refundId) != 1) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
        if (userCouponMapper.returnAfterRefund(wallet.getId(), userId, orderId, wallet.getMerchantId()) != 1) {
            throw new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID);
        }
    }

    private boolean releasedFromOrder(UserCoupon wallet, String orderId) {
        if (wallet.getOrderId() == null) {
            return wallet.getUseTime() == null && (Integer.valueOf(CouponEnums.COUPON_UNUSED).equals(wallet.getStatus())
                    || Integer.valueOf(CouponEnums.COUPON_EXPIRED).equals(wallet.getStatus()));
        }
        return StringUtils.hasText(wallet.getOrderId()) && !orderId.equals(wallet.getOrderId())
                && (Integer.valueOf(CouponEnums.COUPON_LOCKED).equals(wallet.getStatus())
                || Integer.valueOf(CouponEnums.COUPON_USED).equals(wallet.getStatus()));
    }

    @Override
    public synchronized int sweepExpiredLocks() {
        int handled = 0;
        SweepCursor cursor = nextSweep == null
                ? new SweepCursor(LocalDateTime.now().minusMinutes(LOCK_TIMEOUT_MINUTES), null, null) : nextSweep;
        for (int batch = 0; batch < SWEEP_MAX_BATCHES; batch++) {
            List<CouponSettlement> expired = settlementMapper.findExpiredLocked(
                    cursor.deadline(), cursor.afterTime(), cursor.afterId(), SWEEP_BATCH_SIZE);
            for (CouponSettlement settlement : expired) {
                try {
                    if (reconcileSingleExpiredLock(settlement)) {
                        handled++;
                    }
                } catch (Exception e) {
                    log.error("巡检超时锁券结算单异常 settlementId={} orderId={}",
                            settlement.getId(), settlement.getOrderId(), e);
                }
            }
            if (expired.size() < SWEEP_BATCH_SIZE) {
                nextSweep = null;
                break;
            }
            CouponSettlement last = expired.get(expired.size() - 1);
            cursor = new SweepCursor(cursor.deadline(), last.getLockTime(), last.getId());
            nextSweep = cursor;
        }
        return handled;
    }

    private boolean reconcileSingleExpiredLock(CouponSettlement settlement) {
        R<OrderQueryResult> orderResp;
        try {
            orderResp = orderFeignClient.getOrder(settlement.getOrderId(), settlement.getUserId());
        } catch (Exception e) {
            log.warn("巡检超时锁券查询订单失败，跳过本轮 orderId={} cause={}",
                    settlement.getOrderId(), e.getMessage());
            return false;
        }
        if (orderResp == null || !orderResp.isSuccess()) {
            return false;
        }
        OrderQueryResult order = orderResp.getData();
        if (order != null
                && Integer.valueOf(1).equals(order.getStatus())
                && settlement.getUserCouponId().equals(order.getCouponId())) {
            settleByOrder(settlement.getOrderId(), settlement.getUserId(), order.getCouponId());
            return true;
        }
        if (shouldReleaseLockedSettlement(order, settlement.getUserCouponId())) {
            releaseSettlementByOrderAndCoupon(
                    settlement.getUserId(), settlement.getOrderId(), settlement.getUserCouponId());
            return true;
        }
        return false;
    }

    private boolean shouldReleaseLockedSettlement(OrderQueryResult order, Long userCouponId) {
        if (order == null
                || Integer.valueOf(1).equals(order.getStatus())
                || Integer.valueOf(2).equals(order.getStatus())) {
            return true;
        }
        return order.getCouponId() != null && !userCouponId.equals(order.getCouponId());
    }

    private void releaseSettlementByOrderAndCoupon(Long userId, String orderId, Long userCouponId) {
        transitionLockedSettlement(userId, orderId, userCouponId, CouponEnums.SETTLEMENT_CANCELLED, false);
    }

    private void transitionLockedSettlement(
            Long userId,
            String orderId,
            Long userCouponId,
            int targetStatus,
            boolean settle) {
        transitionLockedSettlement(userId, orderId, userCouponId, targetStatus, settle, false);
    }

    private void transitionLockedSettlement(Long userId, String orderId, Long userCouponId,
                                            int targetStatus, boolean settle, boolean exact) {
        AtomicReference<Long> affectedUserId = new AtomicReference<>(exact ? null : userId);
        Boolean completed = transactionTemplate.execute(tx -> {
            CouponSettlement settlement = findSettlementByOrderAndCoupon(userId, orderId, userCouponId);
            if (exact && settlement != null && (!orderId.equals(settlement.getOrderId())
                    || !userId.equals(settlement.getUserId()) || !userCouponId.equals(settlement.getUserCouponId()))) {
                throw new DataIntegrityViolationException("Unexpected settlement identity");
            }
            if (settlement != null && settlement.getUserId() != null) {
                affectedUserId.set(settlement.getUserId());
            }
            if (settlement == null || Integer.valueOf(targetStatus).equals(settlement.getStatus())) {
                return Boolean.TRUE;
            }
            if (settle && Integer.valueOf(CouponEnums.SETTLEMENT_REFUNDED).equals(settlement.getStatus())) {
                affectedUserId.set(null);
                return Boolean.TRUE;
            }
            if (!Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(settlement.getStatus())) {
                log.warn("结算单处于非锁定态，跳过变更 orderId={} couponId={} status={} targetStatus={}",
                        orderId, userCouponId, settlement.getStatus(), targetStatus);
                return Boolean.TRUE;
            }
            int updated = settle
                    ? settlementMapper.advanceToSettled(settlement.getId(), settlement.getUserId())
                    : settlementMapper.advanceToCancelled(settlement.getId(), settlement.getUserId());
            if (updated == 0) {
                return Boolean.FALSE;
            }
            int couponUpdated;
            if (exact) {
                couponUpdated = guardedRedemption.settleWallet(List.of(new SettlementKey(userId, orderId, userCouponId)));
            } else if (settle) {
                couponUpdated = userCouponMapper.settleLockedCoupon(
                        settlement.getUserCouponId(), settlement.getUserId(), orderId);
            } else {
                couponUpdated = userCouponMapper.unlockLockedCoupon(
                        settlement.getUserCouponId(), settlement.getUserId(), orderId);
            }
            if (couponUpdated == 0) {
                throw new IllegalStateException(
                        "优惠券状态与结算单不一致 orderId=" + orderId + " couponId=" + userCouponId);
            }
            log.info(settle ? "优惠券正式核销成功 orderId={} userId={} couponId={}"
                            : "优惠券解锁释放成功 orderId={} userId={} couponId={}",
                    orderId, settlement.getUserId(), userCouponId);
            return Boolean.TRUE;
        });
        if (!Boolean.FALSE.equals(completed)) {
            Long targetUserId = affectedUserId.get();
            if (targetUserId != null) {
                userCouponCacheService.evictUnusedCoupons(targetUserId);
            }
            return;
        }
        CouponSettlement latest = findSettlementByOrderAndCoupon(userId, orderId, userCouponId);
        if (latest == null || Integer.valueOf(targetStatus).equals(latest.getStatus())) {
            return;
        }
        if (!Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(latest.getStatus())) {
            log.warn("结算单并发推进为其他终态，幂等跳过 orderId={} couponId={} status={} targetStatus={}",
                    orderId, userCouponId, latest.getStatus(), targetStatus);
            return;
        }
        throw new IllegalStateException(
                "推进结算单状态失败 orderId=" + orderId + " couponId=" + userCouponId + " target=" + targetStatus);
    }

    private CouponSettlement findSettlementByOrderAndCoupon(Long userId, String orderId, Long userCouponId) {
        if (userId != null) {
            return settlementMapper.selectByOrderAndCoupon(userId, orderId, userCouponId);
        }
        return settlementMapper.selectByOrderAndCouponWithoutUser(orderId, userCouponId);
    }

    private UserCoupon loadOwnedCoupon(Long userCouponId, Long userId) {
        long loadStart = lockMetrics.start();
        UserCoupon coupon;
        try {
            coupon = userCouponMapper.selectForLock(userCouponId, userId, LocalDateTime.now(couponClock));
            lockMetrics.recordStage(Stage.LOAD_COUPON, coupon != null ? Result.HIT : Result.MISS, loadStart);
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.LOAD_COUPON, Result.ERROR, loadStart);
            throw ex;
        }
        if (coupon != null) {
            return coupon;
        }
        long fallbackStart = lockMetrics.start();
        UserCoupon existing;
        try {
            existing = userCouponMapper.selectById(userCouponId);
            lockMetrics.recordStage(Stage.LOAD_COUPON_OWNER_CHECK, existing != null ? Result.HIT : Result.MISS, fallbackStart);
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.LOAD_COUPON_OWNER_CHECK, Result.ERROR, fallbackStart);
            throw ex;
        }
        if (existing != null && !userId.equals(existing.getUserId())) {
            throw new BizException(ResultCode.COUPON_NOT_OWNED);
        }
        throw new BizException(ResultCode.NOT_FOUND);
    }

    private CouponLockResult replayLock(
            CouponSettlement existed,
            CouponLockRequest request,
            String orderId,
            UserCoupon loadedCoupon) {
        if (existed == null) {
            throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
        }
        if (!Objects.equals(existed.getUserId(), request.getUserId())
                || !Objects.equals(existed.getOrderId(), orderId)
                || !Objects.equals(existed.getUserCouponId(), request.getUserCouponId())) {
            throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
        }
        CouponPricing.requireMerchant(existed.getIssuerMerchantId(), request.getMerchantId());
        if (Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(existed.getStatus())
                || Integer.valueOf(CouponEnums.SETTLEMENT_SETTLED).equals(existed.getStatus())) {
            UserCoupon coupon = loadedCoupon != null ? loadedCoupon : loadReplayCoupon(request);
            if (coupon == null
                    || !Objects.equals(coupon.getId(), request.getUserCouponId())
                    || !Objects.equals(coupon.getUserId(), request.getUserId())
                    || !Objects.equals(coupon.getMerchantId(), existed.getIssuerMerchantId())
                    || !Objects.equals(coupon.getTemplateId(), existed.getTemplateId())) {
                throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
            }
            return buildLockResult(coupon, existed.getDiscountAmount(), existed.getPayAmount());
        }
        throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
    }

    private UserCoupon loadReplayCoupon(CouponLockRequest request) {
        long start = lockMetrics.start();
        try {
            UserCoupon coupon = userCouponMapper.selectByIdAndUser(request.getUserCouponId(), request.getUserId());
            lockMetrics.recordStage(Stage.REPLAY_LOAD, coupon != null ? Result.HIT : Result.MISS, start);
            return coupon;
        } catch (RuntimeException | Error ex) {
            lockMetrics.recordStage(Stage.REPLAY_LOAD, Result.ERROR, start);
            throw ex;
        }
    }

    private CouponPricingRule ruleOf(UserCoupon coupon) {
        int target = coupon.getTarget() == null ? CouponEnums.TARGET_ALL : coupon.getTarget();
        return new CouponPricingRule(
                coupon.getType() == null ? 0 : coupon.getType(),
                coupon.getDiscountValue(),
                coupon.getMaxDiscountAmount(),
                coupon.getThreshold(),
                target,
                coupon.getProductCode());
    }

    private CouponLockResult buildLockResult(
            UserCoupon coupon,
            BigDecimal discountAmount,
            BigDecimal payAmount) {
        CouponLockResult result = new CouponLockResult();
        result.setUserCouponId(coupon.getId());
        result.setDiscountAmount(discountAmount);
        result.setPayAmount(payAmount);
        result.setType(coupon.getType());
        result.setDiscountValue(coupon.getDiscountValue());
        result.setMaxDiscountAmount(coupon.getMaxDiscountAmount());
        result.setThreshold(coupon.getThreshold());
        result.setTarget(coupon.getTarget() == null ? Integer.valueOf(CouponEnums.TARGET_ALL) : coupon.getTarget());
        result.setProductCode(coupon.getProductCode());
        result.setMerchantId(coupon.getMerchantId());
        return result;
    }
}
