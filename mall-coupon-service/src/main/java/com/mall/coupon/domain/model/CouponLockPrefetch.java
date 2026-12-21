package com.mall.coupon.domain.model;

import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import lombok.Data;

import java.math.BigDecimal;
import java.util.Objects;

@Data
public class CouponLockPrefetch {

    private Long couponId;
    private Long couponUserId;
    private Long couponTemplateId;
    private Long couponMerchantId;
    private Integer couponType;
    private BigDecimal couponDiscountValue;
    private BigDecimal couponMaxDiscountAmount;
    private BigDecimal couponThreshold;
    private Integer couponTarget;
    private String couponProductCode;
    private Integer couponStatus;
    private Boolean couponDeadlineReached;

    private Long settlementId;
    private Long settlementUserId;
    private String settlementOrderId;
    private Long settlementUserCouponId;
    private Long settlementTemplateId;
    private Long settlementIssuerMerchantId;
    private Integer settlementStatus;
    private BigDecimal settlementDiscountAmount;
    private BigDecimal settlementPayAmount;

    public boolean hasSettlement() {
        return settlementId != null
                || settlementUserId != null
                || settlementOrderId != null
                || settlementUserCouponId != null
                || settlementTemplateId != null
                || settlementIssuerMerchantId != null
                || settlementStatus != null
                || settlementDiscountAmount != null
                || settlementPayAmount != null;
    }

    public boolean hasCompleteSettlement() {
        return settlementId != null
                && settlementUserId != null
                && settlementOrderId != null
                && settlementUserCouponId != null
                && settlementTemplateId != null
                && settlementStatus != null
                && settlementDiscountAmount != null
                && settlementPayAmount != null;
    }

    public boolean hasCompleteCoupon() {
        return couponId != null
                && couponUserId != null
                && couponTemplateId != null
                && couponStatus != null
                && couponDeadlineReached != null;
    }

    public boolean matchesCoupon(Long expectedUserId, Long expectedCouponId) {
        return hasCompleteCoupon()
                && Objects.equals(couponId, expectedCouponId)
                && Objects.equals(couponUserId, expectedUserId);
    }

    public UserCoupon toCoupon() {
        UserCoupon coupon = new UserCoupon();
        coupon.setId(couponId);
        coupon.setUserId(couponUserId);
        coupon.setTemplateId(couponTemplateId);
        coupon.setMerchantId(couponMerchantId);
        coupon.setType(couponType);
        coupon.setDiscountValue(couponDiscountValue);
        coupon.setMaxDiscountAmount(couponMaxDiscountAmount);
        coupon.setThreshold(couponThreshold);
        coupon.setTarget(couponTarget);
        coupon.setProductCode(couponProductCode);
        coupon.setStatus(couponStatus);
        coupon.setDeadlineReached(Boolean.TRUE.equals(couponDeadlineReached));
        return coupon;
    }

    public CouponSettlement toSettlement() {
        CouponSettlement settlement = new CouponSettlement();
        settlement.setId(settlementId);
        settlement.setUserId(settlementUserId);
        settlement.setOrderId(settlementOrderId);
        settlement.setUserCouponId(settlementUserCouponId);
        settlement.setTemplateId(settlementTemplateId);
        settlement.setIssuerMerchantId(settlementIssuerMerchantId);
        settlement.setStatus(settlementStatus);
        settlement.setDiscountAmount(settlementDiscountAmount);
        settlement.setPayAmount(settlementPayAmount);
        return settlement;
    }
}
