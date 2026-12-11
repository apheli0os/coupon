package com.mall.order.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingResult;
import com.mall.common.pricing.CouponPricingRule;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.seckill.SeckillReservationStore.Claim;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderCommitMetrics;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderServiceImpl implements OrderService {

    private final SeckillOrderMapper orderMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final LuaScriptExecutor luaExecutor;
    private final TransactionTemplate transactionTemplate;
    private final OrderCommitMetrics commitMetrics;
    private final CouponFeignClient couponFeignClient;
    private final SeckillReservationStore reservations;
    private final ReleasedReservationMapper receipts;
    private final AdmissionFeignClient admissions;
    private final LocalPayments payments;

    @Override
    public void createSeckillOrder(SeckillOrderMessage message) {
        long startedNanos = System.nanoTime();
        long receivedMillis = System.currentTimeMillis();
        boolean tracked = Boolean.TRUE.equals(message.getReservationTracked());
        String tokenKey = RedisKey.seckillOrderToken(message.getActivityId(), message.getOrderId());
        if (!shouldInsert(message, tokenKey, tracked)) {
            return;
        }

        SeckillOrder order = newOrder(message);
        try {
            orderMapper.insert(order);
        } catch (DuplicateKeyException e) {
            if (Boolean.TRUE.equals(message.getDurableAdmission())) {
                if (orderMapper.findOwned(message.getOrderId(), message.getUserId()) == null) {
                    throw e;
                }
                return;
            }
            if (!completeExisting(message, tokenKey, tracked)) {
                throw e;
            }
            return;
        }
        runAfterCommit(() -> {
            commitMetrics.record(message.getProducerSendMillis(), receivedMillis, startedNanos);
            completeReservation(message, tokenKey);
        });
        log.debug("秒杀订单落库成功 orderId={} userId={}", order.getOrderId(), order.getUserId());
    }

    @Override
    public void createSeckillOrders(List<SeckillOrderMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        long startedNanos = System.nanoTime();
        long receivedMillis = System.currentTimeMillis();
        Map<Long, List<IndexedMessage>> byActivity = new LinkedHashMap<>();
        Set<ReservationIdentity> trackedOrders = new HashSet<>();
        List<IndexedMessage> pending = new ArrayList<>(messages.size());
        int index = 0;
        for (SeckillOrderMessage message : messages) {
            IndexedMessage item = new IndexedMessage(index, message);
            if (!isBatchReservation(message)) {
                pending.add(item);
            } else if (trackedOrders.add(ReservationIdentity.of(message))) {
                pending.add(item);
                byActivity.computeIfAbsent(message.getActivityId(), activity -> new ArrayList<>()).add(item);
            }
            index++;
        }

        Map<Integer, Claim> claims = claimReservations(byActivity);
        List<BatchOrder> orders = new ArrayList<>();
        SeckillOrderBatchFailure failure = null;
        for (IndexedMessage item : pending) {
            Claim claim = claims.get(item.index());
            if (claim == Claim.FIRST || claim == Claim.RESUMED) {
                orders.add(new BatchOrder(item, newOrder(item.message())));
            } else if (claim == null && failure == null) {
                try {
                    createSeckillOrder(item.message());
                } catch (RuntimeException e) {
                    failure = new SeckillOrderBatchFailure(item.index(), e);
                }
            }
        }
        SeckillOrderBatchFailure conflict = insertAndCompleteBatch(orders, receivedMillis, startedNanos);
        if (conflict != null && (failure == null || conflict.index() < failure.index())) {
            throw conflict;
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public void createDurableSeckillOrders(List<SeckillOrderMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        long startedNanos = System.nanoTime();
        long receivedMillis = System.currentTimeMillis();
        Set<OrderOwner> seen = new HashSet<>();
        List<IndexedMessage> items = new ArrayList<>(messages.size());
        int index = 0;
        for (var message : messages) {
            if (seen.add(new OrderOwner(message.getOrderId(), message.getUserId()))) {
                items.add(new IndexedMessage(index, message));
            }
            index++;
        }
        List<SeckillOrder> candidates = items.stream().map(item -> newOrder(item.message())).toList();
        try {
            transactionTemplate.execute(status -> orderMapper.insertBatchStrict(candidates));
        } catch (RuntimeException failure) {
            if (!isPerRecordSqlFailure(failure)) {
                throw failure;
            }
            insertDurableOrdersIndividually(items, receivedMillis, startedNanos);
            return;
        }
        items.forEach(item -> commitMetrics.record(item.message().getProducerSendMillis(), receivedMillis, startedNanos));
    }

    private void insertDurableOrdersIndividually(List<IndexedMessage> items, long receivedMillis, long startedNanos) {
        for (var item : items) {
            try {
                insertDurableOrder(item.message(), receivedMillis, startedNanos);
            } catch (RuntimeException failure) {
                if (isPerRecordSqlFailure(failure)) {
                    throw new SeckillOrderBatchFailure(item.index(), failure);
                }
                throw failure;
            }
        }
    }

    private void insertDurableOrder(SeckillOrderMessage message, long receivedMillis, long startedNanos) {
        try {
            orderMapper.insert(newOrder(message));
        } catch (DuplicateKeyException duplicate) {
            if (message.getUserId() == null || orderMapper.findOwned(message.getOrderId(), message.getUserId()) == null) {
                throw duplicate;
            }
            return;
        }
        commitMetrics.record(message.getProducerSendMillis(), receivedMillis, startedNanos);
    }

    private static boolean isPerRecordSqlFailure(RuntimeException failure) {
        return failure instanceof DataIntegrityViolationException || failure instanceof UncategorizedSQLException;
    }

    private record OrderOwner(String orderId, Long userId) { }

    private static boolean isBatchReservation(SeckillOrderMessage message) {
        return !Boolean.TRUE.equals(message.getDurableAdmission()) && Boolean.TRUE.equals(message.getReservationTracked());
    }

    private Map<Integer, Claim> claimReservations(Map<Long, List<IndexedMessage>> byActivity) {
        Map<Integer, Claim> claims = new HashMap<>();
        byActivity.forEach((activityId, items) -> {
            try {
                List<Claim> activityClaims = reservations.claimBatchForCreation(
                        activityId, items.stream().map(IndexedMessage::message).toList());
                for (int index = 0; index < items.size(); index++) {
                    claims.put(items.get(index).index(), activityClaims.get(index));
                }
            } catch (RuntimeException e) {
                log.warn("批量认领预占失败，逐单重试 activityId={}", activityId, e);
            }
        });
        return claims;
    }

    private SeckillOrderBatchFailure insertAndCompleteBatch(List<BatchOrder> orders, long receivedMillis, long startedNanos) {
        if (orders.isEmpty()) {
            return null;
        }
        List<SeckillOrder> candidates = orders.stream().map(BatchOrder::order).toList();
        Set<ReservationIdentity> owned = Objects.requireNonNull(transactionTemplate.execute(status -> {
            int inserted = orderMapper.insertBatchIgnore(candidates);
            List<SeckillOrder> ownedOrders = inserted == candidates.size() ? candidates : orderMapper.findOwnedBatch(candidates);
            return ownedOrders.stream().map(ReservationIdentity::of).collect(Collectors.toSet());
        }));

        Map<Long, List<String>> confirmedByActivity = new LinkedHashMap<>();
        List<SeckillOrderMessage> confirmedCandidates = new ArrayList<>();
        SeckillOrderBatchFailure conflict = null;
        for (BatchOrder entry : orders) {
            SeckillOrder order = entry.order();
            if (owned.contains(ReservationIdentity.of(order))) {
                confirmedByActivity.computeIfAbsent(order.getActivityId(), activity -> new ArrayList<>()).add(order.getOrderId());
                confirmedCandidates.add(entry.item().message());
            } else if (conflict == null) {
                conflict = new SeckillOrderBatchFailure(entry.item().index(),
                        new DuplicateKeyException("Claimed order was not inserted: " + order.getOrderId()));
            }
        }
        runAfterCommit(() -> {
            confirmedByActivity.forEach(this::completeReservations);
            confirmedCandidates.forEach(message -> commitMetrics.record(message.getProducerSendMillis(), receivedMillis, startedNanos));
        });
        return conflict;
    }

    private void completeReservations(Long activityId, List<String> orderIds) {
        try {
            reservations.completeBatch(activityId, orderIds);
        } catch (RuntimeException e) {
            log.warn("订单已落库，批量预占清理待重试 activityId={} count={}", activityId, orderIds.size(), e);
        }
    }

    private record IndexedMessage(int index, SeckillOrderMessage message) { }

    private record BatchOrder(IndexedMessage item, SeckillOrder order) { }

    private record ReservationIdentity(String orderId, Long userId, Long activityId, Integer stockBucket) {
        private static ReservationIdentity of(SeckillOrder order) {
            return new ReservationIdentity(order.getOrderId(), order.getUserId(), order.getActivityId(), order.getStockBucket());
        }

        private static ReservationIdentity of(SeckillOrderMessage message) {
            return new ReservationIdentity(message.getOrderId(), message.getUserId(), message.getActivityId(), message.getStockBucket());
        }
    }

    private static SeckillOrder newOrder(SeckillOrderMessage message) {
        SeckillOrder order = new SeckillOrder();
        order.setOrderId(message.getOrderId());
        order.setUserId(message.getUserId());
        order.setActivityId(message.getActivityId());
        order.setProductCode(message.getProductCode());
        order.setMerchantId(message.getMerchantId());
        order.setProductName(message.getProductName());
        order.setSeckillPrice(message.getSeckillPrice());
        order.setQuantity(message.getQuantity() == null ? Integer.valueOf(1) : message.getQuantity());
        BigDecimal price = message.getSeckillPrice() == null ? BigDecimal.ZERO : message.getSeckillPrice();
        BigDecimal totalAmount = price.multiply(BigDecimal.valueOf(order.getQuantity()));
        order.setTotalAmount(totalAmount);
        order.setDiscountAmount(BigDecimal.ZERO);
        order.setPayAmount(totalAmount);
        order.setStockBucket(message.getStockBucket() == null ? Integer.valueOf(0) : message.getStockBucket());
        order.setStatus(0);
        order.setStockRestored(0);
        order.setEventFlags(1);
        order.setCreateTime(message.getCreateTime() == null ? LocalDateTime.now() : message.getCreateTime());

        return order;
    }

    private boolean shouldInsert(SeckillOrderMessage message, String tokenKey, boolean tracked) {
        if (Boolean.TRUE.equals(message.getDurableAdmission())) {
            return orderMapper.findOwned(message.getOrderId(), message.getUserId()) == null;
        }
        if (!tracked) {
            return !completeExisting(message, tokenKey, false) && claimLegacyToken(message, tokenKey);
        }
        Claim claim;
        try {
            claim = reservations.claimForCreation(message);
        } catch (RuntimeException failure) {
            if (completeExisting(message, tokenKey, true)) {
                return false;
            }
            throw failure;
        }
        if (claim == Claim.FIRST) {
            return true;
        }
        if (claim == Claim.REJECTED) {
            log.warn("预占未获认领，跳过建单 orderId={} activityId={}", message.getOrderId(), message.getActivityId());
            return false;
        }
        return !completeExisting(message, tokenKey, true);
    }

    private boolean completeExisting(SeckillOrderMessage message, String tokenKey, boolean tracked) {
        SeckillOrder existing = orderMapper.findOwned(message.getOrderId(), message.getUserId());
        if (existing == null || tracked && !ReservationIdentity.of(existing).equals(ReservationIdentity.of(message))) {
            return false;
        }
        if (tracked || !Integer.valueOf(2).equals(existing.getStatus())) {
            runAfterCommit(() -> completeReservation(message, tokenKey));
        }
        log.info("订单已存在，幂等跳过 orderId={} status={}", message.getOrderId(), existing.getStatus());
        return true;
    }

    private boolean claimLegacyToken(SeckillOrderMessage message, String tokenKey) {
        long[] result = luaExecutor.parse(luaExecutor.execute(
                LuaScriptExecutor.SCRIPT_TOKEN_CLAIM, List.of(tokenKey),
                message.getOrderId(), RedisKey.TOKEN_TTL_SECONDS));
        if (result[0] == 1L) {
            return true;
        }
        compensateExpiredTokenQuietly(message, tokenKey);
        log.warn("秒杀凭证已过期、已释放或不匹配，拒绝落单 orderId={} activityId={} userId={}",
                message.getOrderId(), message.getActivityId(), message.getUserId());
        return false;
    }

    private void completeReservation(SeckillOrderMessage message, String tokenKey) {
        if (Boolean.TRUE.equals(message.getDurableAdmission())) {
            return;
        }
        if (!Boolean.TRUE.equals(message.getReservationTracked())) {
            markTokenConsumed(tokenKey, message.getOrderId());
            return;
        }
        try {
            reservations.complete(message.getActivityId(), message.getOrderId());
        } catch (RuntimeException e) {
            log.warn("订单已落库，预占清理待重试 orderId={}", message.getOrderId(), e);
        }
    }

    @Override
    public List<SeckillOrder> findExpiredUnpaid(int limit) {
        return orderMapper.findExpiredUnpaid(limit);
    }

    @Override
    public long outstandingStockCountForCutover(long activityId) {
        return orderMapper.outstandingStockCountForCutover(activityId);
    }

    @Override
    public List<SeckillOrder> findPendingStockRestore(int limit) {
        return orderMapper.findPendingStockRestore(limit);
    }

    @Override
    public SeckillOrder findByActivityAndUser(Long activityId, Long userId) {
        return orderMapper.findByActivityAndUser(activityId, userId);
    }

    @Override
    public SeckillOrder findByOrderId(String orderId) {
        return orderMapper.selectById(orderId);
    }

    @Override
    public SeckillOrder findByOrderIdForUser(String orderId, long userId, boolean isAdmin) {
        SeckillOrder order = isAdmin ? orderMapper.selectById(orderId) : orderMapper.findOwned(orderId, userId);
        if (order == null) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return order;
    }

    @Override
    public OrderQueryResult queryResult(Long activityId, Long userId, String orderId) {
        if (orderId == null) {
            return toQueryResult(findByActivityAndUser(activityId, userId));
        }
        SeckillOrder order = orderMapper.findByReceipt(activityId, userId, orderId);
        if (order != null) {
            return toQueryResult(order);
        }
        ReleaseReason reason = receipts.find(userId, activityId, orderId);
        if (reason == null) {
            return null;
        }
        OrderQueryResult released = new OrderQueryResult();
        released.setReceiptOrderId(orderId);
        released.setReleaseReason(reason);
        return released;
    }

    @Override
    public OrderQueryResult queryByOrderId(String orderId, Long userId) {
        return toQueryResult(userId == null ? orderMapper.selectById(orderId) : orderMapper.findOwned(orderId, userId));
    }

    @Override
    public boolean exists(String orderId) {
        return orderMapper.selectById(orderId) != null;
    }

    @Override
    public void pay(String orderId, long userId) {
        payments.pay(orderId, userId);
    }

    @Override
    public SeckillOrder applyCoupon(String orderId, long userId, Long userCouponId) {
        if (!StringUtils.hasText(orderId) || userCouponId == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单号或优惠券 ID 不能为空");
        }
        SeckillOrder order = findByOrderIdForUser(orderId, userId, false);
        if (!Integer.valueOf(0).equals(order.getStatus())) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (order.getCouponId() != null) {
            if (order.getCouponId().equals(userCouponId)) {
                return order;
            }
            throw new BizException(ResultCode.ORDER_COUPON_ALREADY_APPLIED);
        }

        CouponLockRequest lockRequest = new CouponLockRequest();
        lockRequest.setUserId(userId);
        lockRequest.setOrderId(orderId);
        lockRequest.setUserCouponId(userCouponId);
        lockRequest.setOrderAmount(order.getTotalAmount());
        lockRequest.setProductCode(order.getProductCode());
        lockRequest.setMerchantId(order.getMerchantId());

        R<CouponLockResult> lockResp;
        try {
            lockResp = couponFeignClient.lockCoupon(lockRequest);
        } catch (Exception e) {
            log.error("调用优惠券锁券服务失败 orderId={} userId={} couponId={} cause={}",
                    orderId, userId, userCouponId, e.getMessage());
            throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券服务暂不可用，请稍后重试");
        }
        if (lockResp == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券服务暂不可用，请稍后重试");
        }
        if (!lockResp.isSuccess()) {
            throw new BizException(lockResp.getCode(), lockResp.getMessage());
        }
        CouponLockResult lock = lockResp.getData();
        if (lock == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券服务响应异常");
        }

        verifyCrossPricingOrUnlock(order, userId, userCouponId, lock);

        int updated = orderMapper.applyCoupon(
                orderId, userId, userCouponId, lock.getDiscountAmount(), lock.getPayAmount());
        if (updated == 0) {
            SeckillOrder latest = orderMapper.findOwned(orderId, userId);
            if (latest != null && userCouponId.equals(latest.getCouponId())) {
                return latest;
            }
            unlockCouponQuietly(userId, orderId, userCouponId);
            if (latest != null && latest.getCouponId() != null) {
                throw new BizException(ResultCode.ORDER_COUPON_ALREADY_APPLIED);
            }
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        return orderMapper.findOwned(orderId, userId);
    }

    private void verifyCrossPricingOrUnlock(
            SeckillOrder order,
            long userId,
            Long userCouponId,
            CouponLockResult lock) {
        CouponPricingResult verified;
        try {
            CouponPricing.requireMerchant(lock.getMerchantId(), order.getMerchantId());
            CouponPricingRule rule = new CouponPricingRule(
                    lock.getType() == null ? 0 : lock.getType(),
                    lock.getDiscountValue(),
                    lock.getMaxDiscountAmount(),
                    lock.getThreshold(),
                    lock.getTarget() == null ? 0 : lock.getTarget(),
                    lock.getProductCode());
            verified = CouponPricing.calculate(
                    rule, order.getTotalAmount(), order.getProductCode());
        } catch (BizException ex) {
            unlockCouponQuietly(userId, order.getOrderId(), userCouponId);
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
        }
        if (lock.getDiscountAmount() == null
                || lock.getPayAmount() == null
                || verified.discountAmount().compareTo(lock.getDiscountAmount()) != 0
                || verified.payAmount().compareTo(lock.getPayAmount()) != 0) {
            unlockCouponQuietly(userId, order.getOrderId(), userCouponId);
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
        }
    }

    private void unlockCouponQuietly(long userId, String orderId, Long userCouponId) {
        try {
            CouponUnlockRequest unlockReq = new CouponUnlockRequest();
            unlockReq.setUserId(userId);
            unlockReq.setOrderId(orderId);
            unlockReq.setUserCouponId(userCouponId);
            couponFeignClient.unlockCoupon(unlockReq);
        } catch (Exception e) {
            log.error("补偿解锁优惠券失败，待巡检任务兜底 orderId={} userId={} couponId={}",
                    orderId, userId, userCouponId, e);
        }
    }

    @Override
    public void cancel(String orderId, long userId, boolean isAdmin) {
        SeckillOrder cancelled = transactionTemplate.execute(status -> {
            SeckillOrder order = findByOrderIdForUser(orderId, userId, isAdmin);
            if (orderMapper.cancel(orderId, order.getUserId()) == 0) {
                throw new BizException(ResultCode.ORDER_STATUS_INVALID);
            }
            return order;
        });
        if (cancelled != null) {
            tryRestoreStockQuietly(cancelled);
        }
    }

    @Override
    public boolean cancelExpired(SeckillOrder order) {
        if (orderMapper.cancelExpired(order.getOrderId(), order.getUserId()) == 0) {
            return false;
        }
        runAfterCommit(() -> tryRestoreStockQuietly(order));
        return true;
    }

    @Override
    public void restoreStockForCancelledOrder(SeckillOrder order) {
        int bucket = order.getStockBucket() == null ? 0 : order.getStockBucket();
        R<Boolean> result;
        if (bucket == SeckillOrderMessage.DURABLE_STOCK_BUCKET || bucket == SeckillOrderMessage.ORDINARY_STOCK) {
            long scope = bucket == SeckillOrderMessage.ORDINARY_STOCK ? 0 : order.getActivityId();
            result = admissions.release(scope, order.getUserId(), order.getOrderId());
        } else {
            result = admissions.releaseLegacy(order.getActivityId(), order.getUserId(), order.getOrderId(), bucket);
        }
        if (result == null || !result.isSuccess() || !Boolean.TRUE.equals(result.getData())) {
            throw new IllegalStateException("Outstanding admission release " + order.getOrderId());
        }
        orderMapper.markStockRestored(order.getOrderId(), order.getUserId());
    }

    private void tryRestoreStockQuietly(SeckillOrder order) {
        try {
            restoreStockForCancelledOrder(order);
        } catch (Exception e) {
            // DB 已落 stock_restored=0，后台定时任务会在下轮扫描幂等补齐归还，避免永久丢库存
            log.error("取消订单归还 Redis 库存失败，待后台补偿重试 orderId={}", order.getOrderId(), e);
        }
    }

    private void compensateExpiredTokenQuietly(SeckillOrderMessage message, String tokenKey) {
        try {
            int bucket = message.getStockBucket() == null ? 0 : message.getStockBucket();
            long[] res = luaExecutor.parse(luaExecutor.execute(
                    LuaScriptExecutor.SCRIPT_SECKILL_EXPIRE_COMPENSATE,
                    List.of(
                            RedisKey.seckillStockBucket(message.getActivityId(), bucket),
                            RedisKey.seckillUsers(message.getActivityId()),
                            tokenKey,
                            RedisKey.seckillOrderRollbackGuard(message.getActivityId(), message.getOrderId()),
                            RedisKey.seckillReservationOwners(message.getActivityId())),
                    String.valueOf(message.getUserId()),
                    RedisKey.ROLLBACK_GUARD_TTL_SECONDS));
            if (res[0] == 0L) {
                log.info("秒杀凭证 TTL 过期，消费端已幂等归还预扣库存 orderId={} activityId={} userId={} bucket={}",
                        message.getOrderId(), message.getActivityId(), message.getUserId(), bucket);
            }
        } catch (Exception e) {
            log.error("秒杀凭证过期补偿归还 Redis 库存失败 orderId={} activityId={}",
                    message.getOrderId(), message.getActivityId(), e);
        }
    }

    private void runAfterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    private void markTokenConsumed(String tokenKey, String orderId) {
        try {
            stringRedisTemplate.opsForValue().set(tokenKey, "CONSUMED:" + orderId,
                    Duration.ofSeconds(RedisKey.CONSUMED_TOKEN_TTL_SECONDS));
        } catch (Exception e) {
            log.warn("回写已消费 token 失败（不影响 DB 幂等） orderId={}", orderId, e);
        }
    }

    private OrderQueryResult toQueryResult(SeckillOrder order) {
        if (order == null) {
            return null;
        }
        OrderQueryResult result = new OrderQueryResult();
        result.setOrderId(order.getOrderId());
        result.setUserId(order.getUserId());
        result.setStatus(order.getStatus());
        result.setStockRestored(order.getStockRestored());
        result.setStatusDesc(statusDesc(order.getStatus()));
        result.setProductCode(order.getProductCode());
        result.setMerchantId(order.getMerchantId());
        result.setProductName(order.getProductName());
        result.setTotalAmount(order.getTotalAmount());
        result.setCouponId(order.getCouponId());
        result.setDiscountAmount(order.getDiscountAmount());
        result.setPayAmount(order.getPayAmount() == null ? order.getTotalAmount() : order.getPayAmount());
        return result;
    }

    private String statusDesc(Integer status) {
        if (status == null) {
            return "未知状态";
        }
        return switch (status) {
            case 0 -> "待支付";
            case 1 -> "已支付";
            case 2 -> "已取消";
            default -> "未知状态";
        };
    }
}
