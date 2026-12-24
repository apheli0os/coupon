package com.mall.order.domain.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public final class LocalPayment {

    private LocalPayment() {
    }

    public enum Event { CAPTURE, REFUND }

    public enum MerchantStatus { PENDING, PAID }

    public record Receipt(String orderId, String paymentStatus, MerchantStatus merchantStatus) {
        public static Receipt captured(String orderId, MerchantStatus state) {
            return new Receipt(orderId, "CAPTURED", state);
        }
    }

    public enum State { PAID, REFUND_PENDING, REFUNDED }

    public enum Reason { SETTLED, REQUESTED, AMOUNT_MISMATCH, ORDER_CLOSED, CHANNEL_REVERSED }

    public record Charge(String orderId, BigDecimal capturedAmount, LocalDateTime capturedAt, LocalDateTime refundedAt) {
    }

    public record Ledger(String orderId, BigDecimal capturedAmount, LocalDateTime paidAt, BigDecimal refundedAmount,
                         LocalDateTime refundedAt, State state, Reason reason) {
    }

    public record ConfirmationRead(String channelOrderId, BigDecimal channelAmount, LocalDateTime capturedAt,
                                   LocalDateTime channelRefundedAt, String ledgerOrderId, BigDecimal ledgerAmount,
                                   LocalDateTime paidAt, BigDecimal refundedAmount, LocalDateTime ledgerRefundedAt,
                                   State state, Reason reason) {
        public Charge charge() {
            return new Charge(channelOrderId, channelAmount, capturedAt, channelRefundedAt);
        }

        public Ledger ledger() {
            return ledgerOrderId == null ? null
                    : new Ledger(ledgerOrderId, ledgerAmount, paidAt, refundedAmount, ledgerRefundedAt, state, reason);
        }
    }

    public record DetailRead(String ownedOrderId, String ledgerOrderId, BigDecimal capturedAmount,
                             LocalDateTime paidAt, BigDecimal refundedAmount, LocalDateTime refundedAt,
                             State state, Reason reason) {
        public Ledger ledger() {
            return ledgerOrderId == null ? null
                    : new Ledger(ledgerOrderId, capturedAmount, paidAt, refundedAmount, refundedAt, state, reason);
        }
    }

    public record Delivery(long userId, String orderId) {
    }

    public record Comparison(String orderId, Charge channel, Ledger merchant, String result) {
    }

    public record Statement(List<Comparison> records, String nextCursor) {
        public Statement {
            records = List.copyOf(records);
        }
    }
}
