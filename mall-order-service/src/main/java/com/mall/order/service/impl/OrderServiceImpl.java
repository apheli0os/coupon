package com.mall.order.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.exception.BizException;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.message.LegacyStockReturn;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.pricing.CouponPricingResult;
import com.mall.common.pricing.CouponPricingRule;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.seckill.SeckillReservationStore.Claim;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.Receipt;
import com.mall.order.domain.dto.OrderSweepPage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderCommitMetrics;
import com.mall.order.service.OrderService;
import com.mall.order.service.OrderShardRouting;
import com.mall.order.service.SeckillOrderBatchFailure;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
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
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Service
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
    private final KafkaDurableRecordMapper kafkaDurableRecords;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private volatile boolean sharded;
    private volatile boolean shardGrouped;
    private volatile boolean combinedPaymentRead;
    private volatile boolean guardedCouponBind;
    private volatile boolean directCouponBind;
    private volatile Counter directCouponBinds;
    private volatile LocalCouponBindBatcher couponBindBatcher;

    @Autowired(required = false)
    void configureOptimizations(Environment environment, ObjectProvider<MeterRegistry> registryProvider) {
        if (environment == null) {
            sharded = false;
            shardGrouped = false;
            combinedPaymentRead = false;
            guardedCouponBind = false;
            directCouponBind = false;
            directCouponBinds = null;
            couponBindBatcher = null;
            return;
        }
        sharded = OrderShardRouting.sharded(environment);
        shardGrouped = OrderShardRouting.shardGroupedEnabled(environment);
        combinedPaymentRead = OrderShardRouting.combinedPaymentReadEnabled(environment);
        MeterRegistry registry = registryProvider == null ? null : registryProvider.getIfAvailable();
        guardedCouponBind = !sharded && environment.getProperty("mall.order.coupon.guarded-bind", Boolean.class, false);
        directCouponBind = !sharded && environment.getProperty("mall.order.coupon.direct-bind", Boolean.class, false);
        if (registry != null) {
            registry.gauge("mall.order.coupon.bind.guarded", this, service -> service.guardedCouponBind ? 1.0 : 0.0);
            registry.gauge("mall.order.coupon.bind.direct.enabled", this, service -> service.directCouponBind ? 1.0 : 0.0);
            directCouponBinds = registry.counter("mall.order.coupon.bind.direct");
        } else {
            directCouponBinds = null;
        }
        couponBindBatcher = new LocalCouponBindBatcher(this::tryBindCouponBatch, environment, registry);
    }

    public OrderServiceImpl(
            SeckillOrderMapper orderMapper,
            StringRedisTemplate stringRedisTemplate,
            LuaScriptExecutor luaExecutor,
            TransactionTemplate transactionTemplate,
            OrderCommitMetrics commitMetrics,
            CouponFeignClient couponFeignClient,
            SeckillReservationStore reservations,
            ReleasedReservationMapper receipts,
            AdmissionFeignClient admissions,
            LocalPayments payments) {
        this(orderMapper, stringRedisTemplate, luaExecutor, transactionTemplate, commitMetrics,
                couponFeignClient, reservations, receipts, admissions, payments, null, null);
    }

    @Autowired
    public OrderServiceImpl(
            SeckillOrderMapper orderMapper,
            StringRedisTemplate stringRedisTemplate,
            LuaScriptExecutor luaExecutor,
            TransactionTemplate transactionTemplate,
            OrderCommitMetrics commitMetrics,
            CouponFeignClient couponFeignClient,
            SeckillReservationStore reservations,
            ReleasedReservationMapper receipts,
            AdmissionFeignClient admissions,
            LocalPayments payments,
            KafkaDurableRecordMapper kafkaDurableRecords,
            KafkaTemplate<String, Object> kafkaTemplate) {
        this.orderMapper = orderMapper;
        this.stringRedisTemplate = stringRedisTemplate;
        this.luaExecutor = luaExecutor;
        this.transactionTemplate = transactionTemplate;
        this.commitMetrics = commitMetrics;
        this.couponFeignClient = couponFeignClient;
        this.reservations = reservations;
        this.receipts = receipts;
        this.admissions = admissions;
        this.payments = payments;
        this.kafkaDurableRecords = kafkaDurableRecords;
        this.kafkaTemplate = kafkaTemplate;
    }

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
        Map<String, OrderOwner> owners = new HashMap<>();
        List<IndexedMessage> items = new ArrayList<>(messages.size());
        int index = 0;
        for (var message : messages) {
            var owner = OrderOwner.of(message);
            var previous = owners.putIfAbsent(owner.orderId(), owner);
            if (previous == null) {
                items.add(new IndexedMessage(index, message));
            } else if (!previous.equals(owner)) {
                insertDurableBatch(items, receivedMillis, startedNanos);
                throw new SeckillOrderBatchFailure(index, new DuplicateKeyException("Conflicting owners in order batch"));
            }
            index++;
        }
        insertDurableBatch(items, receivedMillis, startedNanos);
    }

    private void insertDurableBatch(List<IndexedMessage> items, long receivedMillis, long startedNanos) {
        List<SeckillOrder> candidates = items.stream().map(item -> newOrder(item.message())).toList();
        RuntimeException failure = tryStrictInsert(candidates);
        if (failure instanceof DuplicateKeyException && items.size() > 1
                && candidates.stream().allMatch(row -> row.getOrderId() != null && row.getUserId() != null)) {
            var persisted = orderMapper.findOwnedBatch(candidates).stream()
                    .map(row -> new OrderOwner(row.getOrderId(), row.getUserId())).collect(Collectors.toSet());
            var fresh = items.stream().filter(item -> !persisted.contains(OrderOwner.of(item.message()))).toList();
            if (fresh.isEmpty()) {
                return;
            }
            if (fresh.size() < items.size()) {
                items = fresh;
                failure = tryStrictInsert(fresh.stream().map(item -> newOrder(item.message())).toList());
            }
        }
        if (failure != null) {
            insertDurableOrdersIndividually(items, receivedMillis, startedNanos);
            return;
        }
        items.forEach(item -> commitMetrics.record(item.message().getProducerSendMillis(), receivedMillis, startedNanos));
    }

    private RuntimeException tryStrictInsert(List<SeckillOrder> candidates) {
        try {
            transactionTemplate.execute(status -> orderMapper.insertBatchStrict(candidates));
            return null;
        } catch (RuntimeException failure) {
            if (!SeckillOrderBatchFailure.isRecordFailure(failure)) {
                throw failure;
            }
            return failure;
        }
    }

    private void insertDurableOrdersIndividually(List<IndexedMessage> items, long receivedMillis, long startedNanos) {
        for (var item : items) {
            try {
                insertDurableOrder(item.message(), receivedMillis, startedNanos);
            } catch (RuntimeException failure) {
                if (SeckillOrderBatchFailure.isRecordFailure(failure)) {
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

    private record OrderOwner(String orderId, Long userId) {
        static OrderOwner of(SeckillOrderMessage message) {
            return new OrderOwner(message.getOrderId(), message.getUserId());
        }
    }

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
    public List<SeckillOrder> expiredUnpaidPage(OrderSweepPage page) {
        return orderMapper.expiredUnpaidPage(page);
    }

    @Override
    public long outstandingStockCountForCutover(long activityId) {
        return orderMapper.outstandingStockCountForCutover(activityId);
    }

    @Override
    public List<SeckillOrder> pendingStockRestorePage(OrderSweepPage page) {
        return orderMapper.pendingStockRestorePage(page);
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
        OrderQueryResult order = orderMapper.readReceiptResult(activityId, userId, orderId);
        if (order != null) {
            return completeOwnedResult(order, orderId, userId);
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
        if (userId == null) {
            return toQueryResult(orderMapper.selectById(orderId));
        }
        return completeOwnedResult(orderMapper.readOwnedResult(orderId, userId), orderId, userId);
    }

    private OrderQueryResult completeOwnedResult(OrderQueryResult result, String orderId, Long userId) {
        if (result == null || userId == null || !userId.equals(result.getUserId())
                || orderId == null || !orderId.equals(result.getOrderId())) {
            return null;
        }
        return completeQueryResult(result);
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
    public void payConfirmed(String orderId, long userId, ConfirmedPayment confirmed) {
        if (!StringUtils.hasText(orderId) || confirmed == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单号或确认支付参数不能为空");
        }
        payments.payConfirmed(orderId, userId, confirmed);
    }

    @Override
    public Receipt payWithReceipt(String orderId, long userId, ConfirmedPayment confirmed) {
        if (!StringUtils.hasText(orderId) || confirmed == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单号或确认支付参数不能为空");
        }
        return payments.payWithReceipt(orderId, userId, confirmed);
    }

    @Override
    public SeckillOrder applyCoupon(String orderId, long userId, Long userCouponId) {
        if (!StringUtils.hasText(orderId) || userCouponId == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单号或优惠券 ID 不能为空");
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("applyCoupon must not run inside an active transaction");
        }
        SeckillOrder order;
        boolean precheckCharged;
        if (combinedPaymentRead) {
            SeckillOrderMapper.OwnedOrderPrecheck precheck = orderMapper.findOwnedWithCharge(orderId, userId);
            if (precheck == null || !orderId.equals(precheck.orderId()) || !Long.valueOf(userId).equals(precheck.userId())) {
                throw new BizException(ResultCode.ORDER_NOT_FOUND);
            }
            order = precheck.toOrder();
            precheckCharged = precheck.charged();
        } else {
            order = findByOrderIdForUser(orderId, userId, false);
            if (!orderId.equals(order.getOrderId())) {
                throw new BizException(ResultCode.ORDER_NOT_FOUND);
            }
            precheckCharged = false;
        }
        if (!Integer.valueOf(0).equals(order.getStatus())) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (order.getCouponId() != null) {
            if (order.getCouponId().equals(userCouponId)) {
                return order;
            }
            throw new BizException(ResultCode.ORDER_COUPON_ALREADY_APPLIED);
        }
        if (combinedPaymentRead ? precheckCharged : payments.hasCharge(userId, orderId)) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID, "订单已发起支付，无法修改优惠券");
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
        if (lock == null || !userCouponId.equals(lock.getUserCouponId())) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "优惠券服务响应异常");
        }

        boolean priceMatches = matchesCouponPricing(order, lock);
        LocalCouponBindBatcher batcher = couponBindBatcher;
        CouponBindResult result;
        if (priceMatches && batcher != null) {
            result = batcher.bind(new LocalCouponBindBatcher.BindRequest(order, userId, lock),
                    req -> Objects.requireNonNull(transactionTemplate.execute(
                            status -> bindCouponUnderOrderLock(req.order(), req.userId(), req.lock(), true))),
                    OrderServiceImpl::applyBoundResult);
        } else {
            result = Objects.requireNonNull(transactionTemplate.execute(
                    status -> bindCouponUnderOrderLock(order, userId, lock, priceMatches)));
        }
        if (result.outcome() == CouponBindOutcome.BOUND || result.outcome() == CouponBindOutcome.REPLAYED) {
            return result.order();
        }
        if (result.releaseLock()) {
            unlockCouponQuietly(userId, orderId, userCouponId);
        }
        throw switch (result.outcome()) {
            case NOT_FOUND -> new BizException(ResultCode.ORDER_NOT_FOUND);
            case OTHER_COUPON -> new BizException(ResultCode.ORDER_COUPON_ALREADY_APPLIED);
            case AMOUNT_MISMATCH -> new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
            case PAYMENT_STARTED -> new BizException(ResultCode.ORDER_STATUS_INVALID, "订单已发起支付，无法修改优惠券");
            case INVALID_STATUS -> new BizException(ResultCode.ORDER_STATUS_INVALID);
            default -> new IllegalStateException("Unexpected coupon bind outcome: " + result.outcome());
        };
    }

    private enum CouponBindOutcome {
        BOUND,
        REPLAYED,
        NOT_FOUND,
        OTHER_COUPON,
        AMOUNT_MISMATCH,
        PAYMENT_STARTED,
        INVALID_STATUS
    }

    private record CouponBindResult(CouponBindOutcome outcome, SeckillOrder order, boolean releaseLock) {
        private static CouponBindResult rejected(CouponBindOutcome outcome, boolean releaseLock) {
            return new CouponBindResult(outcome, null, releaseLock);
        }
    }

    private static CouponBindResult applyBoundResult(LocalCouponBindBatcher.BindRequest request) {
        SeckillOrder initial = request.order();
        CouponLockResult lock = request.lock();
        initial.setCouponId(lock.getUserCouponId());
        initial.setDiscountAmount(lock.getDiscountAmount());
        initial.setPayAmount(lock.getPayAmount());
        return new CouponBindResult(CouponBindOutcome.BOUND, initial, false);
    }

    boolean tryBindCouponBatch(List<LocalCouponBindBatcher.BindRequest> requests) {
        if (!shardGrouped || requests == null || requests.size() < 2
                || requests.size() > LocalCouponBindBatcher.BATCH_LIMIT) {
            return false;
        }
        var expectedByOrder = new HashMap<String, LocalCouponBindBatcher.BindRequest>();
        var seenLowercase = new HashSet<String>();
        var seenCoupons = new HashSet<Long>();
        var deliveries = new ArrayList<Delivery>(requests.size());
        for (var request : requests) {
            if (request == null || request.order() == null || request.lock() == null) {
                return false;
            }
            String orderId = request.order().getOrderId();
            Long couponId = request.lock().getUserCouponId();
            BigDecimal expectedTotal = request.order().getTotalAmount();
            BigDecimal discount = request.lock().getDiscountAmount();
            BigDecimal pay = request.lock().getPayAmount();
            if (request.userId() <= 0L || couponId == null || couponId <= 0L
                    || orderId == null || orderId.isBlank() || orderId.length() > 64
                    || orderId.chars().anyMatch(ch -> ch > 0x7f)
                    || expectedTotal == null || discount == null || pay == null
                    || !seenLowercase.add(orderId.toLowerCase(Locale.ROOT))
                    || !seenCoupons.add(couponId)
                    || expectedByOrder.putIfAbsent(orderId, request) != null) {
                return false;
            }
            deliveries.add(new Delivery(request.userId(), orderId));
        }
        if (!OrderShardRouting.sameTableShard(sharded, deliveries)) {
            return false;
        }
        return Boolean.TRUE.equals(transactionTemplate.execute(status -> {
            var remaining = new HashMap<>(expectedByOrder);
            var binds = new ArrayList<SeckillOrderMapper.BatchCouponBind>(deliveries.size());
            for (var locked : orderMapper.lockPaymentBatch(deliveries)) {
                var pending = remaining.remove(locked.orderId());
                if (pending == null || !Long.valueOf(pending.userId()).equals(locked.userId())
                        || !Integer.valueOf(0).equals(locked.status()) || locked.couponId() != null
                        || !locked.payable() || locked.totalAmount() == null
                        || locked.totalAmount().compareTo(pending.order().getTotalAmount()) != 0) {
                    return false;
                }
                binds.add(new SeckillOrderMapper.BatchCouponBind(
                        locked.orderId(), pending.userId(), pending.lock().getUserCouponId(),
                        pending.lock().getDiscountAmount(), pending.lock().getPayAmount()));
            }
            if (!remaining.isEmpty() || !isCouponBindBatchEligible(deliveries, binds.size())) {
                return false;
            }
            if (orderMapper.applyCouponBatch(binds) != binds.size()) {
                status.setRollbackOnly();
                return false;
            }
            return true;
        }));
    }

    private boolean isCouponBindBatchEligible(List<Delivery> deliveries, int expectedCount) {
        if (!sharded) {
            return payments.canBindCouponBatch(deliveries, expectedCount);
        }
        return payments.countBatchCharges(deliveries) == 0
                && orderMapper.countBindableBatch(deliveries) == expectedCount;
    }

    private CouponBindResult bindCouponUnderOrderLock(
            SeckillOrder initial,
            long userId,
            CouponLockResult lock,
            boolean priceMatches) {
        String orderId = initial.getOrderId();
        Long userCouponId = lock.getUserCouponId();
        if (directCouponBind && priceMatches && initial.getTotalAmount() != null) {
            int directUpdated = orderMapper.applyCouponDirectly(new SeckillOrderMapper.DirectCouponBind(
                    orderId, userId, userCouponId, initial.getTotalAmount(), lock.getDiscountAmount(), lock.getPayAmount()));
            if (directUpdated == 1) {
                Counter directCounter = directCouponBinds;
                if (directCounter != null) {
                    directCounter.increment();
                }
                initial.setCouponId(userCouponId);
                initial.setDiscountAmount(lock.getDiscountAmount());
                initial.setPayAmount(lock.getPayAmount());
                return new CouponBindResult(CouponBindOutcome.BOUND, initial, false);
            }
            if (directUpdated != 0) {
                throw new IllegalStateException("Coupon binding must update one owned order");
            }
        }
        SeckillOrderMapper.LockedConfirmedOrder locked = orderMapper.lockConfirmedOrder(orderId, userId);
        if (locked == null || !orderId.equals(locked.orderId()) || !Long.valueOf(userId).equals(locked.userId())) {
            return CouponBindResult.rejected(CouponBindOutcome.NOT_FOUND, false);
        }
        boolean closed = Integer.valueOf(1).equals(locked.status())
                || Integer.valueOf(2).equals(locked.status())
                || Integer.valueOf(3).equals(locked.status());
        if (!priceMatches) {
            boolean releaseLock = locked.couponId() == null ? closed : !userCouponId.equals(locked.couponId());
            return CouponBindResult.rejected(CouponBindOutcome.AMOUNT_MISMATCH, releaseLock);
        }
        if (userCouponId.equals(locked.couponId())) {
            SeckillOrder latest = orderMapper.findOwned(orderId, userId);
            if (latest == null || !orderId.equals(latest.getOrderId()) || !locked.userId().equals(latest.getUserId())
                    || !userCouponId.equals(latest.getCouponId()) || !Objects.equals(locked.status(), latest.getStatus())
                    || locked.payAmount() == null || latest.getPayAmount() == null
                    || locked.payAmount().compareTo(latest.getPayAmount()) != 0) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "请重新查询原订单核对锁券结果");
            }
            return new CouponBindResult(CouponBindOutcome.REPLAYED, latest, false);
        }
        if (locked.couponId() != null) {
            return CouponBindResult.rejected(CouponBindOutcome.OTHER_COUPON, true);
        }
        if (locked.totalAmount() == null || initial.getTotalAmount() == null
                || locked.totalAmount().compareTo(initial.getTotalAmount()) != 0) {
            return CouponBindResult.rejected(CouponBindOutcome.AMOUNT_MISMATCH, closed);
        }
        if (Integer.valueOf(3).equals(locked.status())) {
            return CouponBindResult.rejected(CouponBindOutcome.PAYMENT_STARTED, true);
        }
        if (!Integer.valueOf(0).equals(locked.status())) {
            return CouponBindResult.rejected(CouponBindOutcome.INVALID_STATUS, closed);
        }
        int updated;
        if (guardedCouponBind && locked.payable()) {
            updated = orderMapper.applyCouponIfUncharged(new SeckillOrderMapper.BatchCouponBind(
                    orderId, userId, userCouponId, lock.getDiscountAmount(), lock.getPayAmount()));
            if (updated == 0 && payments.hasCharge(userId, orderId)) {
                return CouponBindResult.rejected(CouponBindOutcome.PAYMENT_STARTED, true);
            }
        } else {
            if (payments.hasCharge(userId, orderId)) {
                return CouponBindResult.rejected(CouponBindOutcome.PAYMENT_STARTED, true);
            }
            if (!locked.payable()) {
                return CouponBindResult.rejected(CouponBindOutcome.INVALID_STATUS, false);
            }
            updated = orderMapper.applyCoupon(orderId, userId, userCouponId, lock.getDiscountAmount(), lock.getPayAmount());
        }
        if (updated == 0) {
            return CouponBindResult.rejected(CouponBindOutcome.INVALID_STATUS, false);
        }
        if (updated != 1) {
            throw new IllegalStateException("Coupon binding must update one owned order");
        }
        initial.setCouponId(userCouponId);
        initial.setDiscountAmount(lock.getDiscountAmount());
        initial.setPayAmount(lock.getPayAmount());
        return new CouponBindResult(CouponBindOutcome.BOUND, initial, false);
    }

    private boolean matchesCouponPricing(SeckillOrder order, CouponLockResult lock) {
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
            return false;
        }
        return lock.getDiscountAmount() != null && lock.getPayAmount() != null
                && verified.discountAmount().compareTo(lock.getDiscountAmount()) == 0
                && verified.payAmount().compareTo(lock.getPayAmount()) == 0;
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
            if (isKafkaDurableOrder(order) && kafkaDurableRecords != null) {
                kafkaDurableRecords.markReleased(orderId, order.getUserId());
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
        if (isKafkaDurableOrder(order) && kafkaDurableRecords != null) {
            kafkaDurableRecords.markReleased(order.getOrderId(), order.getUserId());
        }
        runAfterCommit(() -> tryRestoreStockQuietly(order));
        return true;
    }

    @Override
    public void cancelExpiredBatch(long activity, List<SeckillOrder> orders) {
        if (orders.isEmpty()) {
            return;
        }
        boolean redis = validateReturnBatch(activity, orders);
        if (orderMapper.cancelExpiredBatch(activity, orders) == orders.size()) {
            if (kafkaDurableRecords != null) {
                for (SeckillOrder order : orders) {
                    if (isKafkaDurableOrder(order)) {
                        kafkaDurableRecords.markReleased(order.getOrderId(), order.getUserId());
                    }
                }
            }
            runAfterCommit(() -> restoreBatch(activity, orders, redis));
        }
    }

    @Override
    public void restoreCancelledBatch(long activity, List<SeckillOrder> orders) {
        if (!orders.isEmpty()) {
            restoreBatch(activity, orders, validateReturnBatch(activity, orders));
        }
    }

    private static boolean isKafkaDurableOrder(SeckillOrder order) {
        return order != null && Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(order.getStockBucket());
    }

    private boolean validateReturnBatch(long activity, List<SeckillOrder> orders) {
        var idsInBatch = new HashSet<String>();
        Integer firstBucket = orders.get(0).getStockBucket();
        boolean kafkaDurable = Integer.valueOf(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET).equals(firstBucket);
        boolean redis = firstBucket != null && firstBucket >= 0;
        for (var row : orders) {
            Integer bucket = row.getStockBucket();
            if (activity <= 0 || !Long.valueOf(activity).equals(row.getActivityId()) || row.getUserId() == null
                    || !StringUtils.hasText(row.getOrderId()) || !idsInBatch.add(row.getOrderId())
                    || bucket == null || bucket >= RedisKey.SECKILL_STOCK_BUCKETS) {
                throw new IllegalArgumentException("Inconsistent stock return batch");
            }
            if (kafkaDurable) {
                if (bucket != SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET) {
                    throw new IllegalArgumentException("Inconsistent stock return batch");
                }
            } else if (bucket < SeckillOrderMessage.DURABLE_STOCK_BUCKET || (bucket >= 0) != redis) {
                throw new IllegalArgumentException("Inconsistent stock return batch");
            }
        }
        return redis;
    }

    private void restoreBatch(long activity, List<SeckillOrder> orders, boolean redis) {
        List<SeckillOrder> regular = new ArrayList<>(orders.size());
        for (SeckillOrder row : orders) {
            if (isKafkaDurableOrder(row)) {
                restoreStockForCancelledOrder(row);
            } else {
                regular.add(row);
            }
        }
        if (regular.isEmpty()) {
            return;
        }
        R<List<String>> response;
        if (redis) {
            var returns = regular.stream().map(row ->
                    new LegacyStockReturn(row.getOrderId(), row.getUserId(), activity, row.getStockBucket())).toList();
            response = admissions.releaseLegacyBatch(activity, returns);
        } else {
            var owners = regular.stream().map(row -> new AdmissionOwner(row.getOrderId(), row.getUserId(), activity)).toList();
            response = admissions.releaseBatch(activity, owners);
        }
        if (response == null || !response.isSuccess() || response.getData() == null) {
            throw new IllegalStateException("No stock release acknowledgement for activity " + activity);
        }
        var confirmed = new HashSet<>(response.getData());
        var restored = regular.stream().filter(row -> confirmed.contains(row.getOrderId())).toList();
        if (!restored.isEmpty()) {
            orderMapper.markRestoredBatch(activity, restored);
        }
        if (restored.size() != regular.size()) {
            throw new IllegalStateException("Unconfirmed stock returns for activity " + activity + ": " + (regular.size() - restored.size()));
        }
    }

    @Override
    public void restoreStockForCancelledOrder(SeckillOrder order) {
        if (isKafkaDurableOrder(order)) {
            if (kafkaDurableRecords == null) {
                throw new IllegalStateException("Kafka durable record mapper unavailable for " + order.getOrderId());
            }
            KafkaDurableRecordMapper.DurableRecord record = kafkaDurableRecords.findByOrderId(order.getOrderId());
            if (record == null) {
                throw new IllegalStateException("Missing kafka durable record for " + order.getOrderId());
            }
            restoreKafkaDurableStock(order, record);
            return;
        }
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

    private void restoreKafkaDurableStock(SeckillOrder order, KafkaDurableRecordMapper.DurableRecord record) {
        if (kafkaTemplate == null) {
            throw new IllegalStateException("KafkaTemplate unavailable for kafka durable stock release " + order.getOrderId());
        }
        kafkaDurableRecords.markReleased(order.getOrderId(), order.getUserId());
        SeckillOrderMessage cancelEvent = new SeckillOrderMessage();
        cancelEvent.setOrderId(order.getOrderId());
        cancelEvent.setUserId(order.getUserId());
        cancelEvent.setActivityId(order.getActivityId());
        cancelEvent.setStockBucket(record.stockBucket());
        cancelEvent.setRequestKey(record.requestKey());
        cancelEvent.setAdmissionEpoch(record.admissionEpoch());
        cancelEvent.setAllocationSlot(record.allocationSlot());
        cancelEvent.setAllocationVersion(record.allocationVersion());
        try {
            kafkaTemplate.send(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL,
                    Long.toString(order.getActivityId()), cancelEvent).get(3, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted sending kafka durable cancel " + order.getOrderId(), interrupted);
        } catch (Exception failure) {
            throw new IllegalStateException("Failed sending kafka durable cancel " + order.getOrderId(), failure);
        }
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
        result.setProductCode(order.getProductCode());
        result.setMerchantId(order.getMerchantId());
        result.setProductName(order.getProductName());
        result.setTotalAmount(order.getTotalAmount());
        result.setCouponId(order.getCouponId());
        result.setDiscountAmount(order.getDiscountAmount());
        result.setPayAmount(order.getPayAmount());
        return completeQueryResult(result);
    }

    private OrderQueryResult completeQueryResult(OrderQueryResult result) {
        result.setStatusDesc(statusDesc(result.getStatus()));
        if (result.getPayAmount() == null) {
            result.setPayAmount(result.getTotalAmount());
        }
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
            case 3 -> "已扣款待入账";
            default -> "未知状态";
        };
    }
}
