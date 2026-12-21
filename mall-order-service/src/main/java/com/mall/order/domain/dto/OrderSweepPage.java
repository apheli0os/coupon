package com.mall.order.domain.dto;

import com.mall.order.domain.entity.SeckillOrder;

import java.time.LocalDateTime;

public record OrderSweepPage(Key after, Key through, int limit, boolean descending) {
    public record Key(LocalDateTime created, String orderId) {
        public static Key of(SeckillOrder order) {
            return new Key(order.getCreateTime(), order.getOrderId());
        }
    }

    public static OrderSweepPage first(int limit) {
        return new OrderSweepPage(null, null, limit, false);
    }

    public static OrderSweepPage last() {
        return new OrderSweepPage(null, null, 1, true);
    }
}
