package com.mall.coupon.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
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
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponSettlementService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
public class CouponSettlementServiceImpl implements CouponSettlementService {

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
    private SweepCursor nextSweep;

    private record SweepCursor(LocalDateTime deadline, LocalDateTime afterTime, Long afterId) { }

    @Autowired
    public CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService) {
        this(settlementMapper, userCouponMapper, idGenerator, transactionTemplate, orderFeignClient, userCouponCacheService,
                Clock.systemDefaultZone());
    }

    CouponSettlementServiceImpl(
            CouponSettlementMapper settlementMapper,
            UserCouponMapper userCouponMapper,
            IdGenerator idGenerator,
            TransactionTemplate transactionTemplate,
            OrderFeignClient orderFeignClient,
            UserCouponCacheService userCouponCacheService,
            Clock couponClock) {
        this.settlementMapper = settlementMapper;
        this.userCouponMapper = userCouponMapper;
        this.idGenerator = idGenerator;
        this.transactionTemplate = transactionTemplate;
        this.orderFeignClient = orderFeignClient;
        this.userCouponCacheService = userCouponCacheService;
        this.couponClock = couponClock;
        expirationTransaction = new TransactionTemplate(
                Objects.requireNonNull(transactionTemplate.getTransactionManager()), transactionTemplate);
        expirationTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Override
    public CouponLockResult lockCoupon(CouponLockRequest request) {
        if (request == null
                || request.getUserId() == null
                || !StringUtils.hasText(request.getOrderId())
                || request.getUserCouponId() == null
                || request.getOrderAmount() == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "锁券请求参数不完整");
        }
        String orderId = request.getOrderId().trim();
        CouponSettlement existed = findLock(request, orderId);
        if (existed != null) {
            return replayLock(existed, request, orderId, null);
        }

        UserCoupon coupon = loadOwnedCoupon(request.getUserCouponId(), request.getUserId());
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

        boolean locked;
        try {
            locked = Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
                settlementMapper.insert(settlement);
                if (userCouponMapper.lockCoupon(coupon.getId(), request.getUserId(), orderId, LocalDateTime.now(couponClock)) == 1) {
                    return true;
                }
                tx.setRollbackOnly();
                return false;
            }));
        } catch (DuplicateKeyException dup) {
            return replayLock(findLock(request, orderId), request, orderId, coupon);
        }
        if (!locked) {
            CouponSettlement concurrent = findLock(request, orderId);
            if (concurrent != null && !settlement.getId().equals(concurrent.getId())) {
                return replayLock(concurrent, request, orderId, coupon);
            }
            UserCoupon latest = userCouponMapper.selectForLock(
                    request.getUserCouponId(), request.getUserId(), LocalDateTime.now(couponClock));
            if (latest != null) {
                CouponPricing.requireMerchant(latest.getMerchantId(), request.getMerchantId());
                rejectExpiredCoupon(latest);
            }
            throw new BizException(ResultCode.COUPON_LOCKED);
        }

        onLockCommitted(settlement);
        return buildLockResult(coupon, priced.discountAmount(), priced.payAmount());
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
        Integer updated = expirationTransaction.execute(
                tx -> userCouponMapper.expireUnusedCoupon(couponId, userId, LocalDateTime.now(couponClock)));
        if (updated != null && updated > 0) {
            userCouponCacheService.evictUnusedCoupons(userId);
        }
    }

    private void onLockCommitted(CouponSettlement settlement) {
        Runnable committed = () -> {
            log.info("优惠券锁券成功 userId={} couponId={} orderId={} discount={} pay={}",
                    settlement.getUserId(), settlement.getUserCouponId(), settlement.getOrderId(),
                    settlement.getDiscountAmount(), settlement.getPayAmount());
            userCouponCacheService.evictUnusedCoupons(settlement.getUserId());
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

    private boolean hasTransactionSynchronization() {
        return TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive();
    }

    private CouponSettlement findLock(CouponLockRequest request, String orderId) {
        return settlementMapper.selectByOrderAndCoupon(request.getUserId(), orderId, request.getUserCouponId());
    }

    @Override
    public void settleByOrder(String orderId, Long userId, Long couponId) {
        if (!StringUtils.hasText(orderId) || couponId == null) {
            return;
        }
        transitionLockedSettlement(userId, orderId.trim(), couponId, CouponEnums.SETTLEMENT_SETTLED, true);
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
        if (locked != null && !locked.isEmpty()) {
            for (CouponSettlement settlement : locked) {
                releaseSettlementByOrderAndCoupon(
                        settlement.getUserId(), normalizedOrderId, settlement.getUserCouponId());
            }
            return;
        }
        List<Long> affectedUsers = userId != null
                ? List.of(userId)
                : userCouponMapper.selectUsedUserIdsByOrderId(normalizedOrderId);
        int refunded = userId != null
                ? userCouponMapper.refundByOrderAndUser(userId, normalizedOrderId)
                : userCouponMapper.refundByOrderId(normalizedOrderId);
        if (refunded > 0) {
            if (affectedUsers != null) {
                for (Long affectedUserId : affectedUsers) {
                    userCouponCacheService.evictUnusedCoupons(affectedUserId);
                }
            }
            log.info("订单取消自动退回已核销优惠券 orderId={} userId={} refunded={}",
                    normalizedOrderId, userId, refunded);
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
        AtomicReference<Long> affectedUserId = new AtomicReference<>(userId);
        Boolean completed = transactionTemplate.execute(tx -> {
            CouponSettlement settlement = findSettlementByOrderAndCoupon(userId, orderId, userCouponId);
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
            int couponUpdated = settle
                    ? userCouponMapper.settleLockedCoupon(
                            settlement.getUserCouponId(), settlement.getUserId(), orderId)
                    : userCouponMapper.unlockLockedCoupon(
                            settlement.getUserCouponId(), settlement.getUserId(), orderId);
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
        UserCoupon coupon = userCouponMapper.selectForLock(userCouponId, userId, LocalDateTime.now(couponClock));
        if (coupon != null) {
            return coupon;
        }
        UserCoupon existing = userCouponMapper.selectById(userCouponId);
        if (existing != null && !userId.equals(existing.getUserId())) {
            throw new BizException(ResultCode.COUPON_NOT_OWNED);
        }
        throw new BizException(ResultCode.NOT_FOUND);
    }

    private CouponLockResult replayLock(
            CouponSettlement existed, CouponLockRequest request, String orderId, UserCoupon snapshot) {
        if (existed == null || !Objects.equals(existed.getUserId(), request.getUserId())
                || !Objects.equals(existed.getOrderId(), orderId)
                || !Objects.equals(existed.getUserCouponId(), request.getUserCouponId())) {
            throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
        }
        CouponPricing.requireMerchant(existed.getIssuerMerchantId(), request.getMerchantId());
        if (Integer.valueOf(CouponEnums.SETTLEMENT_LOCKED).equals(existed.getStatus())
                || Integer.valueOf(CouponEnums.SETTLEMENT_SETTLED).equals(existed.getStatus())) {
            UserCoupon coupon = snapshot != null ? snapshot
                    : userCouponMapper.selectByIdAndUser(request.getUserCouponId(), request.getUserId());
            if (coupon == null || !Objects.equals(coupon.getId(), request.getUserCouponId())
                    || !Objects.equals(coupon.getUserId(), request.getUserId())
                    || !Objects.equals(coupon.getMerchantId(), existed.getIssuerMerchantId())
                    || !Objects.equals(coupon.getTemplateId(), existed.getTemplateId())) {
                throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
            }
            return buildLockResult(coupon, existed.getDiscountAmount(), existed.getPayAmount());
        }
        throw new BizException(ResultCode.COUPON_SETTLEMENT_CONFLICT);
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
