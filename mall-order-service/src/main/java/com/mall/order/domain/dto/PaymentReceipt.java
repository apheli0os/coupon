package com.mall.order.domain.dto;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.entity.SeckillOrder;

import java.math.BigDecimal;
import java.math.RoundingMode;

public record PaymentReceipt(String orderId, String userId, String couponId, String payAmount, State state) {
    public enum State { UNCONFIRMED, CAPTURED, PAID, REFUND_PENDING, REFUNDED, CLOSED, REVIEW }

    public static PaymentReceipt from(SeckillOrder order, Charge charge, Ledger ledger) {
        Long coupon = order.getCouponId();
        BigDecimal total = order.getTotalAmount();
        BigDecimal due = order.getPayAmount() == null ? total : order.getPayAmount();
        if (coupon != null && (coupon <= 0 || order.getPayAmount() == null)
                || !validAmount(total) || !validAmount(due) || due.compareTo(total) > 0) {
            throw new BizException(ResultCode.ORDER_AMOUNT_MISMATCH);
        }
        return new PaymentReceipt(order.getOrderId(), order.getUserId().toString(),
                coupon == null ? ConfirmedPayment.NO_COUPON : coupon.toString(),
                due.setScale(2, RoundingMode.UNNECESSARY).toPlainString(), observe(order, due, charge, ledger));
    }

    private static boolean validAmount(BigDecimal value) {
        return value != null && value.signum() >= 0 && value.precision() - value.scale() <= 10
                && value.stripTrailingZeros().scale() <= 2;
    }

    private static State observe(SeckillOrder order, BigDecimal due, Charge charge, Ledger ledger) {
        boolean open = Integer.valueOf(0).equals(order.getStatus()) && order.getPayTime() == null;
        boolean closed = Integer.valueOf(2).equals(order.getStatus()) && order.getPayTime() == null;
        if (charge == null) {
            if (ledger != null) {
                return State.REVIEW;
            }
            return open ? State.UNCONFIRMED : closed ? State.CLOSED : State.REVIEW;
        }
        if (!order.getOrderId().equals(charge.orderId()) || charge.capturedAt() == null
                || charge.capturedAmount() == null || due.compareTo(charge.capturedAmount()) != 0
                || charge.refundedAt() != null && charge.refundedAt().isBefore(charge.capturedAt())) {
            return State.REVIEW;
        }
        if (ledger == null) {
            boolean pending = Integer.valueOf(3).equals(order.getStatus()) && order.getPayTime() == null;
            return (open || pending) && charge.refundedAt() == null ? State.CAPTURED : State.REVIEW;
        }
        if (!order.getOrderId().equals(ledger.orderId()) || ledger.capturedAmount() == null
                || due.compareTo(ledger.capturedAmount()) != 0 || ledger.refundedAmount() == null) {
            return State.REVIEW;
        }
        boolean posted = Integer.valueOf(1).equals(order.getStatus()) && ledger.paidAt() != null
                && ledger.paidAt().equals(order.getPayTime()) && !ledger.paidAt().isBefore(charge.capturedAt());
        boolean uncredited = ledger.refundedAt() == null && ledger.refundedAmount().signum() == 0;
        if (ledger.state() == LocalPayment.State.PAID) {
            return posted && ledger.reason() == Reason.SETTLED && charge.refundedAt() == null && uncredited
                    ? State.PAID : State.REVIEW;
        }
        return refundState(charge, ledger, posted, closed && ledger.paidAt() == null, uncredited);
    }

    private static State refundState(Charge charge, Ledger ledger, boolean posted, boolean closed, boolean uncredited) {
        if (posted && charge.refundedAt() != null && charge.refundedAt().isBefore(ledger.paidAt())) {
            return State.REVIEW;
        }
        boolean requested = posted && ledger.reason() == Reason.REQUESTED || closed && ledger.reason() == Reason.ORDER_CLOSED;
        if (ledger.state() == LocalPayment.State.REFUND_PENDING) {
            return requested && uncredited ? State.REFUND_PENDING : State.REVIEW;
        }
        boolean reversed = (posted || closed) && ledger.reason() == Reason.CHANNEL_REVERSED;
        return ledger.state() == LocalPayment.State.REFUNDED && (requested || reversed)
                && charge.refundedAt() != null && charge.refundedAt().equals(ledger.refundedAt())
                && ledger.refundedAmount().compareTo(charge.capturedAmount()) == 0 ? State.REFUNDED : State.REVIEW;
    }
}
