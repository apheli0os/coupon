package com.mall.order.domain.model;

import com.mall.common.seckill.KafkaDurableReservationStore;

public final class DurableOrderBatch {
    public static final int REDIS_CHUNK = KafkaDurableReservationStore.MAX_BATCH_SIZE;
    public static final int MAX_ORDERS = 256;

    private DurableOrderBatch() { }

    public static boolean supportsLimit(int limit) {
        return limit >= 16 && limit <= MAX_ORDERS && Integer.bitCount(limit) == 1;
    }

    public static int prefixSize(int available) {
        int bounded = Math.min(available, MAX_ORDERS);
        return bounded <= REDIS_CHUNK ? bounded : bounded - bounded % REDIS_CHUNK;
    }
}
