package com.mall.common.message;

public record AdmissionOwner(String orderId, long userId, long activityId) {
    public boolean matches(SeckillOrderMessage message) {
        if (message.getUserId() == null || message.getUserId() != userId || !orderId.equals(message.getOrderId())) {
            return false;
        }
        if (activityId == 0) {
            return message.getActivityId() == null && Integer.valueOf(SeckillOrderMessage.ORDINARY_STOCK).equals(message.getStockBucket());
        }
        return Long.valueOf(activityId).equals(message.getActivityId())
                && Integer.valueOf(SeckillOrderMessage.DURABLE_STOCK_BUCKET).equals(message.getStockBucket());
    }
}
