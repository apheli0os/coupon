package com.mall.coupon.service.impl;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Objects;

@Component
@RequiredArgsConstructor
public class CouponIssueSnapshot {
    private final ObjectMapper json;

    static CouponClaimMessage create(CouponTemplate template, long user, long id, LocalDateTime now) {
        return create(template, user, id, now, TraceIdSupport.currentOrNew());
    }

    static CouponClaimMessage create(CouponTemplate template, long user, long id, LocalDateTime now, String traceId) {
        CouponClaimMessage message = new CouponClaimMessage();
        message.setId(id);
        message.setTemplateId(template.getId());
        message.setUserId(user);
        message.setMerchantId(template.getMerchantId());
        message.setCouponName(template.getName());
        message.setType(template.getType());
        message.setDiscountValue(template.getDiscountValue());
        message.setMaxDiscountAmount(template.getMaxDiscountAmount());
        message.setThreshold(template.getThreshold());
        message.setTarget(Objects.requireNonNullElse(template.getTarget(), CouponEnums.TARGET_ALL));
        message.setProductCode(template.getProductCode());
        message.setStatus(CouponEnums.COUPON_UNUSED);
        message.setCreateTime(now);
        message.setUpdateTime(now);
        LocalDateTime validUntil = now.plusDays(template.getValidDays());
        message.setExpireTime(validUntil.isAfter(template.getEndTime()) ? template.getEndTime() : validUntil);
        message.setReservationTracked(true);
        message.setOriginTraceId(TraceIdSupport.normalizeOrCreate(traceId));
        return message;
    }

    String encode(CouponClaimMessage message) {
        try {
            return json.writeValueAsString(message);
        } catch (JsonProcessingException failure) {
            throw new DataIntegrityViolationException("Cannot persist coupon snapshot", failure);
        }
    }

    CouponClaimMessage decode(CouponIssue issue) {
        try {
            var message = json.readValue(issue.payload(), CouponClaimMessage.class);
            if (message == null || !Objects.equals(message.getId(), issue.claimId())
                    || !Objects.equals(message.getTemplateId(), issue.templateId())
                    || !Objects.equals(message.getUserId(), issue.userId())
                    || !Objects.equals(message.getMerchantId(), issue.merchantId())) {
                throw new DataIntegrityViolationException("Coupon snapshot owner conflict");
            }
            return message;
        } catch (JsonProcessingException failure) {
            throw new DataIntegrityViolationException("Cannot decode coupon snapshot", failure);
        }
    }

    static void verify(CouponClaimMessage request, CouponClaimMessage saved) {
        if (request == null || saved == null) {
            throw new DataIntegrityViolationException("Missing coupon snapshot");
        }
        verify(request, wallet(saved));
        if (!Objects.equals(request.getCreateTime(), saved.getCreateTime())
                || !Objects.equals(request.getExpireTime(), saved.getExpireTime())
                || Boolean.TRUE.equals(request.getReservationTracked()) != Boolean.TRUE.equals(saved.getReservationTracked())) {
            throw new DataIntegrityViolationException("Coupon issue identity conflict");
        }
    }

    static void verify(CouponClaimMessage message, UserCoupon wallet) {
        if (wallet == null || !Objects.equals(message.getId(), wallet.getId())
                || !Objects.equals(message.getTemplateId(), wallet.getTemplateId())
                || !Objects.equals(message.getUserId(), wallet.getUserId())
                || !Objects.equals(message.getMerchantId(), wallet.getMerchantId())
                || !Objects.equals(message.getType(), wallet.getType())
                || !Objects.equals(message.getCouponName(), wallet.getCouponName())
                || !Objects.equals(message.getProductCode(), wallet.getProductCode())
                || !Objects.equals(Objects.requireNonNullElse(message.getTarget(), CouponEnums.TARGET_ALL), wallet.getTarget())
                || !sameAmount(message.getDiscountValue(), wallet.getDiscountValue())
                || !sameAmount(message.getMaxDiscountAmount(), wallet.getMaxDiscountAmount())
                || !sameAmount(message.getThreshold(), wallet.getThreshold())
                || !sameTime(message.getExpireTime(), wallet.getExpireTime())
                || !sameTime(message.getCreateTime(), wallet.getCreateTime())) {
            throw new DataIntegrityViolationException("Wallet row differs from coupon issuance");
        }
    }

    private static boolean sameTime(LocalDateTime expected, LocalDateTime actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return actual.equals(expected) || actual.equals(expected.withNano(0))
                || expected.getNano() >= 500_000_000 && actual.equals(expected.withNano(0).plusSeconds(1));
    }

    private static boolean sameAmount(BigDecimal expected, BigDecimal actual) {
        return expected == null ? actual == null : actual != null && expected.compareTo(actual) == 0;
    }

    static UserCoupon wallet(CouponClaimMessage m) {
        UserCoupon coupon = new UserCoupon();
        coupon.setId(m.getId());
        coupon.setUserId(m.getUserId());
        coupon.setTemplateId(m.getTemplateId());
        coupon.setMerchantId(m.getMerchantId());
        coupon.setCouponName(m.getCouponName());
        coupon.setType(m.getType());
        coupon.setDiscountValue(m.getDiscountValue());
        coupon.setMaxDiscountAmount(m.getMaxDiscountAmount());
        coupon.setThreshold(m.getThreshold());
        coupon.setTarget(Objects.requireNonNullElse(m.getTarget(), CouponEnums.TARGET_ALL));
        coupon.setProductCode(m.getProductCode());
        coupon.setStatus(CouponEnums.COUPON_UNUSED);
        coupon.setExpireTime(m.getExpireTime());
        coupon.setCreateTime(m.getCreateTime());
        coupon.setUpdateTime(m.getCreateTime());
        return coupon;
    }
}
