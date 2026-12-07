package com.mall.seckill.domain.vo;

public record SeckillReceipt(String orderId, State state) {
    public enum State { PROVISIONAL, DURABLY_ACCEPTED }
}
