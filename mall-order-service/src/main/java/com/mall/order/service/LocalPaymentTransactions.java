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
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.LocalPaymentMapper.BatchCharge;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.SeckillOrderMapper.LockedConfirmedOrder;
import com.mall.order.mapper.SeckillOrderMapper.LockedPaymentOrder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@Service
@Transactional(propagation = Propagation.REQUIRES_NEW)
public class LocalPaymentTransactions {

    private final SeckillOrderMapper orders;
    private final LocalPaymentMapper payments;
    private final boolean singleDatabase;
    private final boolean combinedPaymentRead;
    private final boolean combinedCapture;
    private final Counter combinedCaptureHits;

    public LocalPaymentTransactions(SeckillOrderMapper orders, LocalPaymentMapper payments,
                                    Environment environment, MeterRegistry registry) {
        this.orders = orders;
        this.payments = payments;
        singleDatabase = !environment.acceptsProfiles(Profiles.of("sharding"));
        combinedPaymentRead = singleDatabase
                && environment.getProperty("mall.order.payment.combined-read", Boolean.class, false);
        combinedCapture = singleDatabase
                && environment.getProperty("mall.order.payment.combined-capture", Boolean.class, false);
        registry.gauge("mall.order.payment.combined_payment_read", this, service -> service.combinedPaymentRead ? 1.0 : 0.0);
        registry.gauge("mall.order.payment.combined_capture", this, service -> service.combinedCapture ? 1.0 : 0.0);
        combinedCaptureHits = registerCombinedCaptureHits(registry);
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
        validateConfirmation(orderId, expectedPayAmount, expectedCouponId);
        LockedConfirmedOrder order = lockConfirmedOrder(userId, orderId);
        BigDecimal actualAmount = confirmedAmountDue(order);
        Charge existing = payments.charge(userId, orderId);
        if (existing != null) {
            if (existing.capturedAmount() == null || existing.capturedAmount().compareTo(expectedPayAmount) != 0) {
                throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH, "订单金额已变化或与渠道扣款金额不一致，请刷新订单后重新确认");
            }
        } else if (Integer.valueOf(1).equals(order.status()) || !order.payable()) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        requireConfirmedSnapshot(order.couponId(), actualAmount, expectedCouponId, expectedPayAmount);
        if (existing == null) {
            insertUserCapture(userId, orderId, expectedPayAmount);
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
        if (combinedCapture) {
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
        if (!singleDatabase || requests == null || requests.size() < 2 || requests.size() > 16) {
            return false;
        }
        var candidates = new ArrayList<Delivery>(requests.size());
        var confirmations = new HashMap<Delivery, ConfirmedPayment>();
        for (ConfirmedCapture request : requests) {
            if (request == null || request.delivery() == null || request.confirmation() == null) {
                return false;
            }
            candidates.add(request.delivery());
            confirmations.put(request.delivery(), request.confirmation());
        }
        return captureCandidates(candidates, confirmations);
    }

    public boolean captureBatch(List<Delivery> ordersToCharge) {
        if (!singleDatabase || ordersToCharge == null || ordersToCharge.size() < 2 || ordersToCharge.size() > 16) {
            return false;
        }
        return captureCandidates(new ArrayList<>(ordersToCharge), Map.of());
    }

    private boolean captureCandidates(List<Delivery> candidates, Map<Delivery, ConfirmedPayment> confirmations) {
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
        if (!requestedOwners.isEmpty() || !payments.canCaptureBatch(candidates, charges.size())) {
            return false;
        }
        if (payments.insertBatchCharges(charges) != charges.size()) {
            throw new IllegalStateException("Unexpected batch charge insert count");
        }
        return true;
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
        if (charge == null || notification == Event.REFUND && charge.refundedAt() == null) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID, "模拟渠道尚无对应交易凭证");
        }
        if (reportedAmount != null) {
            requireAmount(charge.capturedAmount(), reportedAmount);
        }
        Ledger ledger = combinedPaymentRead ? confirmation.ledger() : payments.ledger(userId, orderId);
        if (ledger == null) {
            Reason reason = recognize(order, charge);
            boolean settled = reason == Reason.SETTLED;
            LocalDateTime paidAt = settled ? orders.findOwned(orderId, userId).getPayTime() : null;
            State state = settled ? State.PAID : State.REFUND_PENDING;
            payments.enter(userId, orderId, charge.capturedAmount(), paidAt, state, reason);
            ledger = new Ledger(orderId, charge.capturedAmount(), paidAt, BigDecimal.ZERO, null, state, reason);
        }
        if (charge.refundedAt() != null && ledger.state() != State.REFUNDED) {
            payments.finishRefund(userId, orderId, charge.refundedAt());
            ledger = payments.ledger(userId, orderId);
        }
        if (ledger.state() == State.REFUND_PENDING) {
            payments.schedule(userId, orderId);
        } else {
            payments.acknowledge(userId, orderId);
        }
        return ledger;
    }

    private Reason recognize(LockedPaymentOrder order, Charge charge) {
        long userId = order.userId();
        String orderId = order.orderId();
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
