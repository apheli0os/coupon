package com.mall.common.message;

public record PaymentCapturedMessage(long userId, String orderId) {
    public static final String TOPIC = "payment-captured-v1";
    public static final String QUARANTINE = "payment-captured-quarantine-v1";
    public record Rejected(String source, int partition, long offset, String reason, Long userId, String orderId) { }

    public static final String GROUP = "order-merchant-posting-v1";
}
