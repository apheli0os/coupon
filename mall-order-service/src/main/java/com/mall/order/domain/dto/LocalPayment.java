package com.mall.order.domain.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public final class LocalPayment {

    private LocalPayment() {
    }

    public enum Event { CAPTURE, REFUND }

    public enum State { PAID, REFUND_PENDING, REFUNDED }

    public enum Reason { SETTLED, REQUESTED, AMOUNT_MISMATCH, ORDER_CLOSED, CHANNEL_REVERSED }

    public record Charge(String orderId, BigDecimal capturedAmount, LocalDateTime capturedAt, LocalDateTime refundedAt) {
    }

    public record Ledger(String orderId, BigDecimal capturedAmount, LocalDateTime paidAt, BigDecimal refundedAmount,
                         LocalDateTime refundedAt, State state, Reason reason) {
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
