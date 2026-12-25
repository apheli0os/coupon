package com.mall.order.domain.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.mall.order.domain.entity.SeckillOrder;
import lombok.EqualsAndHashCode;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Setter
@EqualsAndHashCode(callSuper = true, doNotUseGetters = true)
public final class CheckoutOrderView extends SeckillOrder {
    @JsonIgnore
    private Long postingUser;
    @JsonIgnore
    private String postingOrder;
    @JsonIgnore
    private BigDecimal postingAmount;
    @JsonIgnore
    private LocalDateTime postedAt;
    @JsonIgnore
    private BigDecimal reversedAmount;
    @JsonIgnore
    private LocalDateTime reversedAt;
    @JsonIgnore
    private LocalPayment.State postingState;
    @JsonIgnore
    private LocalPayment.Reason postingReason;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public LocalPayment.Ledger getPayment() {
        BigDecimal expected = getPayAmount() != null || getCouponId() != null ? getPayAmount() : getTotalAmount();
        if (!Integer.valueOf(1).equals(getStatus()) || postingUser == null || !postingUser.equals(getUserId())
                || postingOrder == null || !postingOrder.equals(getOrderId()) || postedAt == null
                || postingState != LocalPayment.State.PAID || postingReason != LocalPayment.Reason.SETTLED
                || reversedAmount == null || reversedAmount.signum() != 0 || reversedAt != null
                || postingAmount == null || expected == null || expected.signum() < 0 || expected.compareTo(postingAmount) != 0) {
            return null;
        }
        return new LocalPayment.Ledger(postingOrder, postingAmount, postedAt, reversedAmount,
                null, postingState, postingReason);
    }
}
