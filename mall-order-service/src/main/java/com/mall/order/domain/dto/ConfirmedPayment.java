package com.mall.order.domain.dto;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;

import java.math.BigDecimal;
import java.util.regex.Pattern;

public record ConfirmedPayment(BigDecimal payAmount, Long couponId) {

    public static final String NO_COUPON = "NONE";
    private static final Pattern AMOUNT_PATTERN = Pattern.compile("^(?:0|[1-9][0-9]{0,9})\\.[0-9]{2}$");
    private static final Pattern COUPON_ID_PATTERN = Pattern.compile("^[1-9][0-9]{0,18}$");

    public static ConfirmedPayment parse(String expectedPayAmount, String expectedCouponId) {
        if (expectedPayAmount == null || !AMOUNT_PATTERN.matcher(expectedPayAmount).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, "确认支付金额格式不合法");
        }
        if (expectedCouponId == null) {
            throw new BizException(ResultCode.PARAM_ERROR, "确认优惠券 ID 不能为空");
        }
        Long couponId;
        if (NO_COUPON.equals(expectedCouponId)) {
            couponId = null;
        } else if (COUPON_ID_PATTERN.matcher(expectedCouponId).matches()) {
            try {
                couponId = Long.parseLong(expectedCouponId);
            } catch (NumberFormatException ex) {
                throw new BizException(ResultCode.PARAM_ERROR, "确认优惠券 ID 格式不合法");
            }
        } else {
            throw new BizException(ResultCode.PARAM_ERROR, "确认优惠券 ID 格式不合法");
        }
        return new ConfirmedPayment(new BigDecimal(expectedPayAmount), couponId);
    }
}
