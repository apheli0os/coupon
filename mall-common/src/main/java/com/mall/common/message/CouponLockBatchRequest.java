package com.mall.common.message;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.io.Serializable;
import java.util.List;

public record CouponLockBatchRequest(
        @NotNull @Size(min = 2, max = CouponLockBatchRequest.MAX_SIZE) List<@NotNull @Valid CouponLockRequest> items) implements Serializable {
    public static final int MAX_SIZE = 16;
    private static final long serialVersionUID = 1L;

    public CouponLockBatchRequest {
        if (items != null) {
            items = List.copyOf(items);
        }
    }
}
