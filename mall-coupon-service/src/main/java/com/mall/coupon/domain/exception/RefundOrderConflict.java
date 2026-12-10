package com.mall.coupon.domain.exception;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;

public final class RefundOrderConflict extends BizException {
    private static final long serialVersionUID = 1L;

    public RefundOrderConflict(ResultCode code) {
        super(code);
    }
}
