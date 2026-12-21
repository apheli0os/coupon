package com.mall.common.exception;

import com.mall.common.ResultCode;

public final class AdmissionBackpressureException extends BizException {
    private static final long serialVersionUID = 1L;

    public AdmissionBackpressureException() {
        this("建单积压或采样过期，请保留请求标识稍后重试");
    }

    private AdmissionBackpressureException(String message) {
        super(ResultCode.SECKILL_SYSTEM_BUSY, message);
    }

    public static AdmissionBackpressureException replayUnavailable() {
        return new AdmissionBackpressureException("回执查询繁忙，请保留原请求标识稍后查询");
    }
}
