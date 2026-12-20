package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

@Service
@Transactional(propagation = Propagation.REQUIRES_NEW)
public class LocalPaymentTransactions {

    private final SeckillOrderMapper orders;
    private final LocalPaymentMapper payments;
    private final boolean combinedCapture;

    public LocalPaymentTransactions(SeckillOrderMapper orders, LocalPaymentMapper payments) {
        this(orders, payments, null);
    }

    @Autowired
    public LocalPaymentTransactions(SeckillOrderMapper orders, LocalPaymentMapper payments, Environment environment) {
        this.orders = orders;
        this.payments = payments;
        combinedCapture = environment != null && !environment.acceptsProfiles(Profiles.of("sharding"))
                && environment.getProperty("mall.order.payment.combined-capture", Boolean.class, false);
    }

    public void capture(long userId, String orderId, BigDecimal providerAmount) {
        SeckillOrder order = lockOrder(userId, orderId);
        Charge existing = payments.charge(userId, orderId);
        if (existing != null) {
            if (providerAmount != null) {
                requireAmount(existing.capturedAmount(), providerAmount);
            }
            return;
        }
        if (Integer.valueOf(1).equals(order.getStatus())) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        if (providerAmount != null) {
            payments.capture(userId, orderId, providerAmount);
            return;
        }
        BigDecimal due = amountDue(order);
        if (combinedCapture) {
            int inserted = payments.captureIfPayable(userId, orderId, due);
            if (inserted == 0) {
                throw new BizException(ResultCode.ORDER_STATUS_INVALID);
            }
            if (inserted != 1) {
                throw new IllegalStateException("Unexpected channel charge insert count");
            }
            return;
        }
        if (!orderId.equals(orders.payableOrder(orderId, userId))) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID);
        }
        payments.capture(userId, orderId, due);
    }

    public Ledger apply(long userId, String orderId, Event notification, BigDecimal reportedAmount) {
        return applyToLockedOrder(lockOrder(userId, orderId), notification, reportedAmount);
    }

    private Ledger applyToLockedOrder(SeckillOrder order, Event notification, BigDecimal reportedAmount) {
        long userId = order.getUserId();
        String orderId = order.getOrderId();
        Charge charge = payments.charge(userId, orderId);
        if (charge == null || notification == Event.REFUND && charge.refundedAt() == null) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID, "模拟渠道尚无对应交易凭证");
        }
        if (reportedAmount != null) {
            requireAmount(charge.capturedAmount(), reportedAmount);
        }
        Ledger ledger = payments.ledger(userId, orderId);
        if (ledger == null) {
            Reason reason = recognize(order, charge);
            boolean settled = reason == Reason.SETTLED;
            payments.enter(userId, orderId, charge.capturedAmount(), settled ? orders.findOwned(orderId, userId).getPayTime() : null,
                    settled ? State.PAID : State.REFUND_PENDING, reason);
            ledger = payments.ledger(userId, orderId);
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

    private Reason recognize(SeckillOrder order, Charge charge) {
        long userId = order.getUserId();
        String orderId = order.getOrderId();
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
        SeckillOrder order = lockOrder(userId, orderId);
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

    private SeckillOrder lockOrder(long userId, String orderId) {
        if (!orderId.equals(orders.lockOwnedForPayment(orderId, userId))) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return orders.findOwned(orderId, userId);
    }

    private static BigDecimal amountDue(SeckillOrder order) {
        return order.getPayAmount() == null ? order.getTotalAmount() : order.getPayAmount();
    }

    private static void requireAmount(BigDecimal expected, BigDecimal actual) {
        if (expected.compareTo(actual) != 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
        }
    }
}
