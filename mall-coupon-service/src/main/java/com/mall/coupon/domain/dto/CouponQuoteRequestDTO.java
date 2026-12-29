package com.mall.coupon.domain.dto;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import jakarta.validation.constraints.DecimalMin;
import lombok.Data;

import java.math.BigDecimal;

@Data
public class CouponQuoteRequestDTO {

    @DecimalMin(value = "0.01", message = "订单金额必须大于 0")
    private BigDecimal orderAmount;

    private String productCode;
    private String orderId;
    private String userCouponId;
    @lombok.ToString.Exclude
    private String quoteContext;

    public Long selectedCouponId() {
        if (userCouponId == null) {
            return null;
        }
        String value = userCouponId;
        if (orderId == null || orderId.isBlank() || value.length() > 19) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        try {
            long id = Long.parseLong(value);
            if (id > 0 && value.equals(Long.toString(id))) {
                return id;
            }
        } catch (NumberFormatException invalid) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        throw new BizException(ResultCode.PARAM_ERROR);
    }
}
