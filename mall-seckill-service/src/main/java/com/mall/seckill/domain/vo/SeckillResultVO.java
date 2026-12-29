package com.mall.seckill.domain.vo;

import lombok.Data;
import com.mall.common.seckill.ReleaseReason;

import java.math.BigDecimal;

/** 抢购结果：orderId 为空表示尚未抢到，前端可定时轮询 */
@Data
public class SeckillResultVO {

    private String orderId;
    private String receiptOrderId;
    private ReleaseReason releaseReason;
    /** 0=待支付 1=已支付 2=已取消 */
    private Integer orderStatus;
    private Integer stockRestored;
    private String statusDesc;
    private String productName;
    private BigDecimal seckillPrice;
    private BigDecimal totalAmount;
    @lombok.ToString.Exclude
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private String quoteContext;
    private String message;

    public String getQuoteContext() {
        if (orderId == null || orderId.isBlank() || !Integer.valueOf(0).equals(orderStatus) || releaseReason != null) {
            return null;
        }
        return quoteContext;
    }
}
