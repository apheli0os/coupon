package com.mall.common.message;

public record PaymentCapturedMessage(long userId, String orderId) {
    public static final String TOPIC = "payment-captured-v1";
    public static final String GROUP = "order-merchant-posting-v1";
}
