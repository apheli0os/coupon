package com.mall.order.domain.dto;

import com.mall.order.domain.entity.SeckillOrder;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record OrderListItem(
        String orderId, String userId, String productName, BigDecimal payAmount, int status, LocalDateTime createTime) {

    public static OrderListItem from(SeckillOrder order) {
        BigDecimal payAmount = order.getPayAmount() == null ? order.getTotalAmount() : order.getPayAmount();
        return new OrderListItem(order.getOrderId(), order.getUserId().toString(), order.getProductName(),
                payAmount, order.getStatus(), order.getCreateTime());
    }
}
