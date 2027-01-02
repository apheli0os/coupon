package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.ConfirmationRead;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.LocalPaymentMapper.BatchCharge;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.LockedConfirmedOrder;
import com.mall.order.mapper.SeckillOrderMapper.LockedPaymentOrder;
import com.mall.order.service.MerchantPostingObserver.Point;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
@Transactional(propagation = Propagation.REQUIRES_NEW)
public class LocalPaymentTransactions {

    static final int DEFAULT_CAPTURE_BATCH_LIMIT = 16;
    static final int DEFAULT_MERCHANT_BATCH_LIMIT = 16;
    static final int WIDE_MERCHANT_BATCH_LIMIT = 32;

    private final SeckillOrderMapper orders;
    private final LocalPaymentMapper payments;
    private final boolean singleDatabase;
    private final boolean sharded;
    private final boolean shardGrouped;
    private final boolean combinedPaymentRead;
    private final boolean combinedCapture;
    private final boolean cacheActiveFlagCheck;
    private final AtomicBoolean activeFlagVerified = new AtomicBoolean();
    private final int guardedBatchLimit;
    private final int merchantBatchLimit;
    private final boolean bulkPosting;
    private final Counter bulkBatches;
    private final Counter bulkOrders;
    private final Counter largeBatches;
    private final Counter largeRows;
    private final Counter combinedCaptureHits;
    private final Counter activeFlagSkipped;
    private MerchantPostingObserver observer;

    @Autowired(required = false)
    void attachObserver(MerchantPostingObserver target) {
        observer = target;
    }

    @Autowired
    public LocalPaymentTransactions(SeckillOrderMapper orders, LocalPaymentMapper payments,
                                    Environment environment, MeterRegistry registry) {
        this(orders, payments, environment, registry,
                configuredGuardedBatchLimit(environment), configuredMerchantBatchLimit(environment));
    }

    private LocalPaymentTransactions(SeckillOrderMapper orders, LocalPaymentMapper payments,
                                     Environment environment, MeterRegistry registry,
                                     int guardedBatchLimit, int merchantBatchLimit) {
        this.orders = orders;
        this.payments = payments;
        sharded = OrderShardRouting.sharded(environment);
        singleDatabase = !sharded;
        this.guardedBatchLimit = guardedBatchLimit;
        this.merchantBatchLimit = merchantBatchLimit;
        shardGrouped = OrderShardRouting.shardGroupedEnabled(environment);
        bulkPosting = shardGrouped && environment.getProperty("mall.order.payment.merchant-bulk-sql", Boolean.class, false);
        combinedPaymentRead = OrderShardRouting.combinedPaymentReadEnabled(environment);
        combinedCapture = shardGrouped
                && environment.getProperty("mall.order.payment.combined-capture", Boolean.class, false);
        cacheActiveFlagCheck = singleDatabase
                && environment.getProperty("mall.order.payment.cache-active-flag-check", Boolean.class, false);
        registry.gauge("mall.order.payment.combined_payment_read", this, service -> service.combinedPaymentRead ? 1.0 : 0.0);
        registry.gauge("mall.order.payment.combined_capture", this, service -> service.combinedCapture ? 1.0 : 0.0);
        registry.gauge("mall.order.payment.cache_active_flag_check", this, service -> service.cacheActiveFlagCheck ? 1.0 : 0.0);
        registry.gauge("mall.order.payment.merchant.bulk.enabled", this, service -> service.bulkPosting ? 1.0 : 0.0);
        registry.gauge("mall.order.payment.shard_grouped", this, service -> service.sharded && service.shardGrouped ? 1.0 : 0.0);
        bulkBatches = registry.counter("mall.order.payment.merchant.bulk.batches");
        bulkOrders = registry.counter("mall.order.payment.merchant.bulk.orders");
        largeBatches = registry.counter("mall.order.payment.merchant.large.batches");
        largeRows = registry.counter("mall.order.payment.merchant.large.rows");
        combinedCaptureHits = registerCombinedCaptureHits(registry);
        activeFlagSkipped = registry.counter("mall.order.payment.active_flag_check_skipped");
    }

    public static int configuredMerchantBatchLimit(Environment environment) {
        String raw = environment.getProperty("mall.order.payment.merchant-batch-size", "1");
        if ("32".equals(raw)) {
            if (OrderShardRouting.sharded(environment)
                    || !"true".equalsIgnoreCase(environment.getProperty("mall.order.payment.async-posting"))
                    || !"true".equalsIgnoreCase(environment.getProperty("mall.order.payment.merchant-bulk-sql"))) {
                throw new IllegalArgumentException(
                        "32-row merchant posting requires one database, async posting and bulk SQL");
            }
            return WIDE_MERCHANT_BATCH_LIMIT;
        }
        int parsed = Integer.parseInt(raw.trim());
        if (parsed < 1 || parsed > DEFAULT_MERCHANT_BATCH_LIMIT) {
            throw new IllegalArgumentException("mall.order.payment.merchant-batch-size must be in 1..16 or 32");
        }
        return DEFAULT_MERCHANT_BATCH_LIMIT;
    }

    static int configuredGuardedBatchLimit(Environment environment) {
        String limit = environment.getProperty("mall.order.payment.guarded-batch-limit", "16");
        if ("16".equals(limit)) {
            return DEFAULT_CAPTURE_BATCH_LIMIT;
        }
        if (!"32".equals(limit)) {
            throw new IllegalArgumentException("mall.order.payment.guarded-batch-limit must be 16 or 32");
        }
        if (OrderShardRouting.sharded(environment)
                || !environment.getProperty("mall.order.payment.capture-batches", Boolean.class, false)
                || !environment.getProperty("mall.order.payment.guarded-batches", Boolean.class, false)
                || environment.getProperty("mall.order.payment.guarded-capture-percent", Integer.class, 0) != 100
                || !"true".equalsIgnoreCase(environment.getProperty("mall.order.payment.async-posting"))) {
            throw new IllegalArgumentException("32-row capture requires one database, async posting and 100% guarded capture batches");
        }
        return 32;
    }

    @Transactional(readOnly = true)
    public Ledger detailInSnapshot(String orderId, long userId) {
        requireOwnedOrder(orderId, userId);
        return payments.ledger(userId, orderId);
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, propagation = Propagation.REQUIRES_NEW)
    public PaymentReceipt receiptInSnapshot(String orderId, long userId) {
        if (userId <= 0 || orderId == null || orderId.isBlank() || orderId.length() > 64) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        var order = requireOwnedOrder(orderId, userId);
        return PaymentReceipt.from(order, payments.charge(userId, orderId), payments.ledger(userId, orderId));
    }

    private SeckillOrder requireOwnedOrder(String orderId, long userId) {
        var order = orders.findOwned(orderId, userId);
        if (order == null || !orderId.equals(order.getOrderId()) || !Long.valueOf(userId).equals(order.getUserId())) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return order;
    }

    public void capture(long userId, String orderId, BigDecimal providerAmount) {
        LockedPaymentOrder order = lockOrder(userId, orderId);
        Charge existing = payments.charge(userId, orderId);
        if (existing != null) {
            if (providerAmount != null) {
                requireAmount(existing.capturedAmount(), providerAmount);
            }
            return;
        }
        if (Integer.valueOf(1).equals(order.status())) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (providerAmount != null) {
            payments.capture(userId, orderId, providerAmount);
            return;
        }
        if (!order.payable()) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        insertUserCapture(userId, orderId, amountDue(order));
    }

    public void captureConfirmed(long userId, String orderId, BigDecimal expectedPayAmount, Long expectedCouponId) {
        captureConfirmed(userId, orderId, expectedPayAmount, expectedCouponId, false);
    }

    public enum PostingAction { PUBLISH, ALREADY_PENDING, CONFIRM }

    public boolean tryConfirmedCapture(long userId, String orderId, ConfirmedPayment confirmed) {
        if (!shardGrouped || !TransactionSynchronizationManager.isActualTransactionActive()) {
            return false;
        }
        validateConfirmation(orderId, confirmed.payAmount(), confirmed.couponId());
        int marked = orders.markConfirmedCapture(orderId, userId, confirmed.payAmount(), confirmed.couponId());
        if (marked == 0) {
            return false;
        }
        requireWrite(marked);
        int inserted;
        try {
            inserted = singleDatabase
                    ? payments.captureMarkedOrder(userId, orderId)
                    : payments.capture(userId, orderId, confirmed.payAmount());
        } catch (DuplicateKeyException existingCharge) {
            inserted = 0;
        }
        if (inserted == 0 || sharded && !Integer.valueOf(1).equals(orders.confirmedActiveWithinDeadline(orderId, userId))) {
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return false;
        }
        requireWrite(inserted);
        return true;
    }

    public PostingAction captureForDelivery(long userId, String orderId, ConfirmedPayment confirmed) {
        return captureConfirmed(userId, orderId, confirmed.payAmount(), confirmed.couponId(), true);
    }

    private PostingAction captureConfirmed(long userId, String orderId, BigDecimal expectedPayAmount, Long expectedCouponId,
                                           boolean deferred) {
        validateConfirmation(orderId, expectedPayAmount, expectedCouponId);
        LockedConfirmedOrder order = lockConfirmedOrder(userId, orderId);
        BigDecimal actualAmount = confirmedAmountDue(order);
        if (deferred && combinedCapture && Integer.valueOf(0).equals(order.status()) && order.payable()) {
            requireConfirmedSnapshot(order.couponId(), actualAmount, expectedCouponId, expectedPayAmount);
            int inserted = payments.captureIfAbsent(userId, orderId, expectedPayAmount);
            if (inserted == 1) {
                recordCombinedCaptureHit();
                finishDeferredCapture(userId, orderId);
                return PostingAction.PUBLISH;
            }
            if (inserted != 0) {
                throw new IllegalStateException("Unexpected channel charge insert count");
            }
        }
        Charge existing = payments.charge(userId, orderId);
        if (existing != null) {
            if (existing.capturedAmount() == null || existing.capturedAmount().compareTo(expectedPayAmount) != 0) {
                throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单金额已变化或与渠道扣款金额不一致，请刷新订单后重新确认");
            }
        } else if (Integer.valueOf(1).equals(order.status()) || !order.payable()) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        requireConfirmedSnapshot(order.couponId(), actualAmount, expectedCouponId, expectedPayAmount);
        if (existing != null) {
            return awaitingPosting(order.status()) && existing.refundedAt() == null
                    ? PostingAction.ALREADY_PENDING : PostingAction.CONFIRM;
        }
        if (!deferred) {
            insertUserCapture(userId, orderId, expectedPayAmount);
            return PostingAction.CONFIRM;
        }
        requireWrite(payments.capture(userId, orderId, expectedPayAmount));
        finishDeferredCapture(userId, orderId);
        return PostingAction.PUBLISH;
    }

    private void finishDeferredCapture(long userId, String orderId) {
        if (orders.markCaptured(orderId, userId) != 1) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (cacheActiveFlagCheck && activeFlagVerified.get()) {
            activeFlagSkipped.increment();
            return;
        }
        if (!Integer.valueOf(1).equals(orders.capturedActiveFlag(orderId, userId))) {
            throw new IllegalStateException("Captured order requires the active order constraint for status 3");
        }
        if (cacheActiveFlagCheck) {
            activeFlagVerified.set(true);
        }
    }

    private static boolean awaitingPosting(Integer status) {
        return Integer.valueOf(3).equals(status);
    }

    private static void requireWrite(int updated) {
        if (updated != 1) {
            throw new IllegalStateException("Expected exactly one payment transition");
        }
    }

    private static void validateConfirmation(String orderId, BigDecimal expectedPayAmount, Long expectedCouponId) {
        if (orderId == null || orderId.isBlank() || expectedPayAmount == null
                || expectedPayAmount.scale() != 2 || expectedPayAmount.signum() < 0
                || expectedCouponId != null && expectedCouponId <= 0L) {
            throw new BizException(ResultCode.PARAM_ERROR, "确认支付参数不合法");
        }
    }

    private void insertUserCapture(long userId, String orderId, BigDecimal amount) {
        if (singleDatabase && combinedCapture) {
            int inserted = payments.captureIfPayable(userId, orderId, amount);
            if (inserted == 0) {
                throw new BizException(ResultCode.ORDER_STATUS_INVALID);
            }
            if (inserted != 1) {
                throw new IllegalStateException("Unexpected channel charge insert count");
            }
            recordCombinedCaptureHit();
            return;
        }
        if (!orderId.equals(orders.payableOrder(orderId, userId))) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        payments.capture(userId, orderId, amount);
    }

    public record ConfirmedCapture(Delivery delivery, ConfirmedPayment confirmation) { }

    public boolean captureConfirmedBatch(List<ConfirmedCapture> requests) {
        if (!shardGrouped || requests == null || requests.size() < 2 || requests.size() > 16) {
            return false;
        }
        var candidates = new ArrayList<Delivery>(requests.size());
        var confirmations = new HashMap<Delivery, ConfirmedPayment>();
        for (ConfirmedCapture request : requests) {
            if (request == null || request.delivery() == null || request.confirmation() == null
                    || confirmations.putIfAbsent(request.delivery(), request.confirmation()) != null) {
                return false;
            }
            candidates.add(request.delivery());
        }
        return captureCandidates(candidates, confirmations);
    }

    public boolean tryConfirmedCaptureBatch(List<ConfirmedCapture> requests) {
        if (!singleDatabase || !TransactionSynchronizationManager.isActualTransactionActive()
                || requests == null || requests.size() < 2 || requests.size() > guardedBatchLimit) {
            return false;
        }
        var ordersSeen = new HashSet<String>();
        var rows = new ArrayList<LocalPaymentMapper.ConfirmedRow>(requests.size());
        for (var request : requests) {
            if (request == null || request.delivery() == null || request.confirmation() == null) {
                return false;
            }
            var candidate = request.delivery();
            var expected = request.confirmation();
            String id = candidate.orderId();
            if (candidate.userId() <= 0L || id == null || id.length() > 64
                    || id.chars().anyMatch(character -> character > 0x7f) || !ordersSeen.add(id)) {
                return false;
            }
            try {
                validateConfirmation(id, expected.payAmount(), expected.couponId());
            } catch (BizException invalid) {
                return false;
            }
            rows.add(new LocalPaymentMapper.ConfirmedRow(candidate.userId(), id, expected.payAmount(), expected.couponId()));
        }
        if (payments.markConfirmedBatch(rows) != rows.size()) {
            return rollbackCaptureBatch();
        }
        try {
            if (payments.captureMarkedBatch(rows) != rows.size()) {
                return rollbackCaptureBatch();
            }
        } catch (DuplicateKeyException duplicate) {
            return rollbackCaptureBatch();
        }
        return true;
    }

    private static boolean rollbackCaptureBatch() {
        TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        return false;
    }

    public boolean captureForDeliveryBatch(List<ConfirmedCapture> requests) {
        if (!shardGrouped || requests == null || requests.size() < 2 || requests.size() > 16) {
            return false;
        }
        var candidates = new ArrayList<Delivery>(requests.size());
        var confirmations = new HashMap<Delivery, ConfirmedPayment>();
        for (ConfirmedCapture request : requests) {
            if (request == null || request.delivery() == null || request.confirmation() == null
                    || confirmations.putIfAbsent(request.delivery(), request.confirmation()) != null) {
                return false;
            }
            candidates.add(request.delivery());
        }
        if (!captureCandidates(candidates, confirmations)) {
            return false;
        }
        if (orders.markCapturedBatch(candidates) != candidates.size()) {
            if (TransactionSynchronizationManager.isActualTransactionActive()) {
                TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
                return false;
            }
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (orders.countCapturedActiveFlags(candidates) != candidates.size()) {
            throw new IllegalStateException("Captured order requires the active order constraint for status 3");
        }
        return true;
    }

    public boolean captureBatch(List<Delivery> ordersToCharge) {
        if (!shardGrouped || ordersToCharge == null || ordersToCharge.size() < 2 || ordersToCharge.size() > 16) {
            return false;
        }
        return captureCandidates(new ArrayList<>(ordersToCharge), Map.of());
    }

    private boolean captureCandidates(List<Delivery> candidates, Map<Delivery, ConfirmedPayment> confirmations) {
        if (!OrderShardRouting.sameTableShard(sharded, candidates)) {
            return false;
        }
        var requestedOwners = new HashMap<String, Long>();
        for (Delivery candidate : candidates) {
            if (candidate == null || candidate.userId() <= 0L || candidate.orderId() == null
                    || candidate.orderId().isBlank() || candidate.orderId().length() > 64
                    || candidate.orderId().chars().anyMatch(character -> character > 0x7f)
                    || requestedOwners.putIfAbsent(candidate.orderId(), candidate.userId()) != null) {
                return false;
            }
        }

        var charges = new ArrayList<BatchCharge>(candidates.size());
        for (LockedConfirmedOrder order : orders.lockPaymentBatch(candidates)) {
            Long owner = requestedOwners.remove(order.orderId());
            BigDecimal amount = order.payAmount() == null ? order.totalAmount() : order.payAmount();
            if (owner == null || !owner.equals(order.userId()) || !Integer.valueOf(0).equals(order.status())
                    || !order.payable() || amount == null) {
                return false;
            }
            if (!confirmations.isEmpty()) {
                var expected = confirmations.get(new Delivery(owner, order.orderId()));
                if (expected == null || !matchesConfirmation(order, expected)) {
                    return false;
                }
            }
            charges.add(new BatchCharge(owner, order.orderId(), amount));
        }
        if (!requestedOwners.isEmpty() || !isCaptureBatchEligible(candidates, charges.size())) {
            return false;
        }
        if (payments.insertBatchCharges(charges) != charges.size()) {
            throw new IllegalStateException("Unexpected batch charge insert count");
        }
        return true;
    }

    private boolean isCaptureBatchEligible(List<Delivery> candidates, int expectedCount) {
        if (!sharded) {
            return payments.canCaptureBatch(candidates, expectedCount);
        }
        return payments.countBatchCharges(candidates) == 0
                && orders.countPayableBatch(candidates) == expectedCount;
    }

    private static boolean matchesConfirmation(LockedConfirmedOrder order, ConfirmedPayment expected) {
        try {
            validateConfirmation(order.orderId(), expected.payAmount(), expected.couponId());
            requireConfirmedSnapshot(order.couponId(), confirmedAmountDue(order), expected.couponId(), expected.payAmount());
            return true;
        } catch (BizException mismatch) {
            return false;
        }
    }

    public Ledger apply(long userId, String orderId, Event notification, BigDecimal reportedAmount) {
        return applyToLockedOrder(lockOrder(userId, orderId), notification, reportedAmount);
    }

    public static final class PostingEvidenceConflict extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public PostingEvidenceConflict() {
            super("Inconsistent pending payment evidence");
        }
    }

    public int postCapturedBatch(List<Delivery> deliveries) {
        MerchantPostingObserver.mark(observer, deliveries, Point.BODY_BEGIN, System.nanoTime());
        int posted = postLockedDeliveries(deliveries);
        MerchantPostingObserver.mark(observer, deliveries, Point.BODY_END, System.nanoTime());
        return posted;
    }

    private int postLockedDeliveries(List<Delivery> deliveries) {
        if (deliveries.isEmpty() || deliveries.size() > merchantBatchLimit) {
            throw new IllegalArgumentException("Invalid merchant batch size");
        }
        if (!singleDatabase) {
            int first = paymentShard(deliveries.get(0).userId());
            if (deliveries.stream().anyMatch(item -> paymentShard(item.userId()) != first)) {
                throw new IllegalArgumentException("Merchant batch spans databases");
            }
        }
        if (bulkPosting && deliveries.size() > 1) {
            OptionalInt postedTogether = postTogether(deliveries);
            if (postedTogether.isPresent()) {
                int size = postedTogether.getAsInt();
                if (size > 1) {
                    countBulkCommit(size);
                }
                return size;
            }
        }
        int posted = 0;
        for (Delivery delivery : deliveries) {
            LockedPaymentOrder order = orders.lockOrderForPayment(delivery.orderId(), delivery.userId());
            if (order == null || !Objects.equals(order.userId(), delivery.userId())
                    || !delivery.orderId().equals(order.orderId())) {
                continue;
            }
            if (awaitingPosting(order.status())) {
                Ledger ledger = applyToLockedOrder(order, Event.CAPTURE, null);
                if (ledger.state() == State.PAID) {
                    posted++;
                }
            }
        }
        return posted;
    }

    private OptionalInt postTogether(List<Delivery> deliveries) {
        if (!OrderShardRouting.sameTableShard(sharded, deliveries)) {
            return OptionalInt.empty();
        }
        var expected = new HashMap<String, Long>();
        for (var item : deliveries) {
            if (item.orderId() == null || item.orderId().isBlank() || item.userId() <= 0
                    || expected.putIfAbsent(item.orderId(), item.userId()) != null) {
                return OptionalInt.empty();
            }
        }
        var amounts = new HashMap<Delivery, BigDecimal>();
        for (var order : orders.lockPaymentBatch(deliveries)) {
            if (order.userId() == null || !order.userId().equals(expected.remove(order.orderId()))) {
                return OptionalInt.empty();
            }
            if (Integer.valueOf(1).equals(order.status())) {
                continue;
            }
            if (!awaitingPosting(order.status())) {
                return OptionalInt.empty();
            }
            BigDecimal amount = order.payAmount() == null ? order.totalAmount() : order.payAmount();
            if (amount == null || amount.signum() < 0) {
                return OptionalInt.empty();
            }
            amounts.put(new Delivery(order.userId(), order.orderId()), amount);
        }
        if (!expected.isEmpty()) {
            return OptionalInt.empty();
        }
        int size = amounts.size();
        if (size == 0) {
            return OptionalInt.of(0);
        }
        var pending = size == deliveries.size() ? deliveries : deliveries.stream().filter(amounts::containsKey).toList();
        var rows = payments.postingRows(pending);
        for (var row : rows) {
            BigDecimal amount = amounts.remove(new Delivery(row.userId(), row.orderId()));
            if (amount == null || row.capturedAt() == null || row.capturedAmount() == null
                    || row.capturedAmount().compareTo(amount) != 0) {
                return OptionalInt.empty();
            }
        }
        if (!amounts.isEmpty()) {
            return OptionalInt.empty();
        }
        if (orders.postCapturedTogether(rows) != size || payments.enterPosted(rows) != size
                || payments.acknowledgePosted(rows) != size) {
            throw new IllegalStateException("Incomplete merchant posting");
        }
        return OptionalInt.of(size);
    }

    private void countBulkCommit(int size) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    try {
                        bulkBatches.increment();
                        bulkOrders.increment(size);
                        if (size > DEFAULT_MERCHANT_BATCH_LIMIT) {
                            largeBatches.increment();
                            largeRows.increment(size);
                        }
                    } catch (RuntimeException ignored) {
                    }
                }
            });
        }
    }

    public static int paymentShard(long userId) {
        return OrderShardRouting.databaseShard(userId);
    }

    private Ledger applyToLockedOrder(LockedPaymentOrder order, Event notification, BigDecimal reportedAmount) {
        long userId = order.userId();
        String orderId = order.orderId();
        ConfirmationRead confirmation = null;
        Charge charge;
        if (combinedPaymentRead) {
            confirmation = payments.confirmation(userId, orderId);
            charge = confirmation == null ? null : confirmation.charge();
        } else {
            charge = payments.charge(userId, orderId);
        }
        boolean pending = awaitingPosting(order.status());
        if (pending && (charge == null || charge.capturedAmount() == null || charge.capturedAt() == null
                || !orderId.equals(charge.orderId()) || amountDue(order) == null)) {
            throw new PostingEvidenceConflict();
        }
        if (charge == null || notification == Event.REFUND && charge.refundedAt() == null) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID, "模拟渠道尚无对应交易凭证");
        }
        if (reportedAmount != null) {
            requireAmount(charge.capturedAmount(), reportedAmount);
        }
        Ledger ledger = combinedPaymentRead ? confirmation.ledger() : payments.ledger(userId, orderId);
        if (pending && ledger != null) {
            throw new PostingEvidenceConflict();
        }
        if (ledger == null) {
            Reason reason = recognize(order, charge);
            boolean settled = reason == Reason.SETTLED;
            LocalDateTime paidAt = null;
            if (settled) {
                paidAt = pending ? charge.capturedAt() : orders.findOwned(orderId, userId).getPayTime();
            }
            State state = settled ? State.PAID : State.REFUND_PENDING;
            int inserted = payments.enter(userId, orderId, charge.capturedAmount(), paidAt, state, reason);
            if (pending) {
                requireWrite(inserted);
            }
            ledger = new Ledger(orderId, charge.capturedAmount(), paidAt, BigDecimal.ZERO, null, state, reason);
        }
        if (charge.refundedAt() != null && ledger.state() != State.REFUNDED) {
            int updated = payments.finishRefund(userId, orderId, charge.refundedAt());
            if (pending) {
                requireWrite(updated);
            }
            ledger = payments.ledger(userId, orderId);
        }
        if (ledger.state() == State.REFUND_PENDING) {
            payments.schedule(userId, orderId);
        } else {
            int acknowledged = payments.acknowledge(userId, orderId);
            if (pending) {
                requireWrite(acknowledged);
            }
        }
        return ledger;
    }

    private Reason recognize(LockedPaymentOrder order, Charge charge) {
        long userId = order.userId();
        String orderId = order.orderId();
        if (awaitingPosting(order.status())) {
            if (charge.refundedAt() != null || charge.capturedAmount().compareTo(amountDue(order)) != 0) {
                requireWrite(orders.reverseCaptured(orderId, userId));
                return charge.refundedAt() != null ? Reason.CHANNEL_REVERSED : Reason.AMOUNT_MISMATCH;
            }
            requireWrite(orders.postCaptured(orderId, userId, charge.capturedAt()));
            return Reason.SETTLED;
        }
        if (charge.refundedAt() != null) {
            orders.cancel(orderId, userId);
            return Reason.CHANNEL_REVERSED;
        }
        if (charge.capturedAmount().compareTo(amountDue(order)) != 0) {
            orders.cancel(orderId, userId);
            return Reason.AMOUNT_MISMATCH;
        }
        if (orders.pay(orderId, userId) == 1) {
            return Reason.SETTLED;
        }
        orders.cancelExpired(orderId, userId);
        return Reason.ORDER_CLOSED;
    }

    public void requestRefund(long userId, String orderId) {
        LockedPaymentOrder order = lockOrder(userId, orderId);
        Ledger ledger = payments.ledger(userId, orderId);
        if (ledger == null) {
            ledger = applyToLockedOrder(order, Event.CAPTURE, null);
        }
        if (ledger.state() != State.REFUNDED) {
            payments.requestRefund(userId, orderId);
            payments.schedule(userId, orderId);
        }
    }

    public void refundAtChannel(long userId, String orderId, BigDecimal providerAmount) {
        lockOrder(userId, orderId);
        Charge charge = payments.charge(userId, orderId);
        if (charge == null) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (providerAmount != null) {
            requireAmount(charge.capturedAmount(), providerAmount);
        } else {
            Ledger ledger = payments.ledger(userId, orderId);
            if (ledger == null || ledger.state() == State.PAID) {
                throw new BizException(ResultCode.ORDER_STATUS_INVALID);
            }
        }
        payments.refund(userId, orderId);
    }

    private LockedPaymentOrder lockOrder(long userId, String orderId) {
        LockedPaymentOrder locked = orders.lockOrderForPayment(orderId, userId);
        if (locked == null || !orderId.equals(locked.orderId()) || !Long.valueOf(userId).equals(locked.userId())) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return locked;
    }

    private LockedConfirmedOrder lockConfirmedOrder(long userId, String orderId) {
        LockedConfirmedOrder locked = orders.lockConfirmedOrder(orderId, userId);
        if (locked == null || !orderId.equals(locked.orderId()) || !Long.valueOf(userId).equals(locked.userId())) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return locked;
    }

    private static BigDecimal amountDue(LockedPaymentOrder order) {
        return order.payAmount() == null ? order.totalAmount() : order.payAmount();
    }

    private static BigDecimal confirmedAmountDue(LockedConfirmedOrder order) {
        Long couponId = order.couponId();
        BigDecimal totalAmount = order.totalAmount();
        BigDecimal payAmount = order.payAmount();
        if (couponId != null && couponId <= 0L) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单优惠券状态异常，请刷新订单后重新确认");
        }
        if (totalAmount != null && totalAmount.signum() < 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单金额异常，请刷新订单后重新确认");
        }
        if (couponId != null && payAmount == null) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单已绑券但应付金额缺失，请刷新订单后重新确认");
        }
        BigDecimal actual = payAmount == null ? totalAmount : payAmount;
        if (actual == null || actual.signum() < 0
                || couponId != null && totalAmount != null && actual.compareTo(totalAmount) > 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单应付金额异常，请刷新订单后重新确认");
        }
        return actual;
    }

    private static void requireConfirmedSnapshot(Long actualCouponId, BigDecimal actualAmount,
                                                 Long expectedCouponId, BigDecimal expectedPayAmount) {
        if (!Objects.equals(actualCouponId, expectedCouponId)) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单优惠券已变化，请刷新订单后重新确认");
        }
        if (actualAmount == null || actualAmount.compareTo(expectedPayAmount) != 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单应付金额已变化，请刷新订单后重新确认");
        }
    }

    private static Counter registerCombinedCaptureHits(MeterRegistry registry) {
        try {
            return registry.counter("mall.checkout.optimization.hits", "path", "combined_capture");
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private void recordCombinedCaptureHit() {
        if (combinedCaptureHits == null) {
            return;
        }
        try {
            combinedCaptureHits.increment();
        } catch (RuntimeException ignored) {
        }
    }

    private static void requireAmount(BigDecimal expected, BigDecimal actual) {
        if (expected.compareTo(actual) != 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
        }
    }
}
