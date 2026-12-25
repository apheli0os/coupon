package com.mall.coupon.domain.dto;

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
}
