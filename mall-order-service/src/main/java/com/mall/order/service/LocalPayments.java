package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Comparison;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.DetailRead;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.domain.dto.LocalPayment.Receipt;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.dto.LocalPayment.Statement;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions.PostingAction;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.TreeSet;

@Service
public class LocalPayments {

    private final LocalPaymentTransactions transactions;
    private final LocalPaymentMapper payments;
    private final SeckillOrderMapper orders;
    private final LocalCaptureBatcher captures;
    private final boolean combinedPaymentRead;
    private PaymentCapturePublisher publisher;

    public LocalPayments(LocalPaymentTransactions transactions, LocalPaymentMapper payments, SeckillOrderMapper orders,
                         Environment environment, MeterRegistry registry) {
        this.transactions = transactions;
        this.payments = payments;
        this.orders = orders;
        captures = new LocalCaptureBatcher(transactions, environment, registry);
        combinedPaymentRead = OrderShardRouting.combinedPaymentReadEnabled(environment);
    }

    @Autowired(required = false)
    void enableAsyncPosting(PaymentCapturePublisher paymentPublisher) {
        publisher = paymentPublisher;
    }

    public Receipt payWithReceipt(String orderId, long userId, ConfirmedPayment confirmed) {
        if (publisher == null) {
            payConfirmed(orderId, userId, confirmed);
            return Receipt.captured(orderId, MerchantStatus.PAID);
        }
        PostingAction action = captures.captureForDelivery(userId, orderId, confirmed);
        if (action == PostingAction.PUBLISH) {
            publisher.publish(new Delivery(userId, orderId));
        }
        if (action == PostingAction.CONFIRM) {
            requirePaid(orderId, userId);
            return Receipt.captured(orderId, MerchantStatus.PAID);
        }
        return Receipt.captured(orderId, MerchantStatus.PENDING);
    }

    public boolean republishIfPending(Delivery task) {
        if (publisher != null && Integer.valueOf(3).equals(orders.paymentStatus(task.orderId(), task.userId()))) {
            publisher.republish(task, () -> payments.backoff(task.userId(), task.orderId()) == 1);
            return true;
        }
        return false;
    }

    public void pay(String orderId, long userId) {
        captures.capture(userId, orderId);
        requirePaid(orderId, userId);
    }

    public void payConfirmed(String orderId, long userId, ConfirmedPayment confirmed) {
        captures.captureConfirmed(userId, orderId, confirmed);
        requirePaid(orderId, userId);
    }

    private void requirePaid(String orderId, long userId) {
        Ledger result = deliver(userId, orderId);
        if (result.state() != State.PAID) {
            throw new BizException(ResultCode.ORDER_STATUS_INVALID, "该笔渠道交易已退款，请查看订单支付记录");
        }
    }

    @Transactional(readOnly = true)
    public boolean hasCharge(long userId, String orderId) {
        return payments.charge(userId, orderId) != null;
    }

    public boolean canBindCouponBatch(List<Delivery> orders, int expectedCount) {
        return payments.canBindCouponBatch(orders, expectedCount);
    }

    public int countBatchCharges(List<Delivery> orders) {
        return payments.countBatchCharges(orders);
    }

    public Ledger refund(String orderId, long userId) {
        transactions.requestRefund(userId, orderId);
        return deliver(userId, orderId);
    }

    public Ledger deliver(long userId, String orderId) {
        Ledger ledger = transactions.apply(userId, orderId, Event.CAPTURE, null);
        if (ledger.state() != State.REFUND_PENDING) {
            return ledger;
        }
        transactions.refundAtChannel(userId, orderId, null);
        return transactions.apply(userId, orderId, Event.REFUND, null);
    }

    public SeckillOrder checkoutView(String orderId, long userId) {
        SeckillOrder order = combinedPaymentRead ? orders.checkoutView(orderId, userId) : orders.findOwned(orderId, userId);
        if (order == null || !orderId.equals(order.getOrderId()) || !Long.valueOf(userId).equals(order.getUserId())) {
            throw new BizException(ResultCode.ORDER_NOT_FOUND);
        }
        return order;
    }

    public Ledger detail(String orderId, long userId) {
        if (combinedPaymentRead) {
            DetailRead row = payments.detail(userId, orderId);
            if (row == null || !orderId.equals(row.ownedOrderId())) {
                throw new BizException(ResultCode.ORDER_NOT_FOUND);
            }
            return row.ledger();
        }
        return transactions.detailInSnapshot(orderId, userId);
    }

    @Transactional(readOnly = true)
    public Statement statement(long userId, String after, int limit) {
        if (limit < 1 || limit > 100 || after.length() > 64) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        var charges = new HashMap<String, Charge>();
        var ledgers = new HashMap<String, Ledger>();
        payments.channelPage(userId, after, limit + 1).forEach(charge -> charges.put(charge.orderId(), charge));
        payments.merchantPage(userId, after, limit + 1).forEach(ledger -> ledgers.put(ledger.orderId(), ledger));
        var ids = new TreeSet<>(charges.keySet());
        ids.addAll(ledgers.keySet());
        var rows = ids.stream().limit(limit).map(id -> {
            Charge charge = charges.get(id);
            Ledger ledger = ledgers.get(id);
            return new Comparison(id, charge, ledger, compare(charge, ledger));
        }).toList();
        return new Statement(rows, ids.size() > limit ? rows.get(rows.size() - 1).orderId() : null);
    }

    static String compare(Charge charge, Ledger ledger) {
        if (charge == null) {
            return "MISSING_CHANNEL";
        }
        if (ledger == null) {
            return "MISSING_MERCHANT";
        }
        if (charge.capturedAmount().compareTo(ledger.capturedAmount()) != 0) {
            return "CAPTURE_AMOUNT_DIFFERENCE";
        }
        if (ledger.state() == State.REFUND_PENDING) {
            return "PENDING_REFUND";
        }
        boolean returned = charge.refundedAt() != null;
        BigDecimal channelRefund = returned ? charge.capturedAmount() : BigDecimal.ZERO;
        if (returned != (ledger.state() == State.REFUNDED) || channelRefund.compareTo(ledger.refundedAmount()) != 0) {
            return "REFUND_DIFFERENCE";
        }
        return "MATCH";
    }
}
