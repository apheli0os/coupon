package com.mall.common.exception;

import com.mall.common.ResultCode;

public final class CouponClaimThrottledException extends BizException {
    private static final long serialVersionUID = 1L;

    public CouponClaimThrottledException() {
        super(ResultCode.TOO_MANY_REQUESTS);
    }
}
