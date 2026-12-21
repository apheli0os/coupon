package com.mall.common.message;

import com.mall.common.constants.RedisKey;

public record LegacyStockReturn(String orderId, long userId, long activityId, Integer bucket) {
    public boolean validFor(long activity) {
        return activity > 0 && activity == activityId && orderId != null && !orderId.isBlank() && orderId.length() <= 64
                && bucket != null && bucket >= 0 && bucket < RedisKey.SECKILL_STOCK_BUCKETS;
    }
}
