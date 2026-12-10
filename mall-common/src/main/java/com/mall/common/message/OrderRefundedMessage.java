package com.mall.common.message;

import lombok.Data;

@Data
public class OrderRefundedMessage {

    private Long userId;
    private String orderId;
    private String refundId;
    private Boolean couponBound;
    private Long couponId;
}
