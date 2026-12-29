package com.mall.common.message;

import java.io.Serializable;
import java.util.List;

public record CouponLockBatchResult(Status status, List<Entry> entries) implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Status {
        LOCKED,
        RETRY_INDIVIDUALLY
    }

    public record Entry(long userId, String orderId, long userCouponId, CouponLockResult result) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    public CouponLockBatchResult {
        if (entries != null) {
            entries = List.copyOf(entries);
        }
    }

    public static CouponLockBatchResult retryIndividually() {
        return new CouponLockBatchResult(Status.RETRY_INDIVIDUALLY, List.of());
    }

    public static CouponLockBatchResult locked(List<Entry> rows) {
        if (rows == null || rows.size() < 2 || rows.size() > CouponLockBatchRequest.MAX_SIZE) {
            throw new IllegalArgumentException("Invalid locked coupon batch size");
        }
        return new CouponLockBatchResult(Status.LOCKED, rows);
    }
}
