package com.mall.coupon.domain.vo;

public record CouponStockReceipt(String operationId, int total, State state) {
    public enum State { PENDING, APPLIED }
}
