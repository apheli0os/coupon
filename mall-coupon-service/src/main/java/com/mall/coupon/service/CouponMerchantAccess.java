package com.mall.coupon.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponMerchantMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.HexFormat;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class CouponMerchantAccess {
    private static final SecureRandom RANDOM = new SecureRandom();
    private final CouponMerchantMapper accounts;
    private final CouponTemplateMapper templates;

    public String bind(long userId, long merchantId) {
        UserContext.requireAdmin();
        if (userId <= 0 || merchantId <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        byte[] secret = new byte[32];
        RANDOM.nextBytes(secret);
        String credential = Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
        accounts.bind(userId, merchantId, HexFormat.of().formatHex(digest(credential)), UUID.randomUUID().toString());
        return credential;
    }

    public String authenticate(long userId, String secret) {
        var credential = accounts.credentials(userId);
        if (secret == null || secret.length() != 43 || credential == null
                || !MessageDigest.isEqual(digest(secret), HexFormat.of().parseHex(credential.hash()))) {
            throw new BizException(ResultCode.UNAUTHORIZED, "商家凭据无效");
        }
        return credential.version();
    }

    private static byte[] digest(String secret) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.US_ASCII));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public Long issuerForManagement() {
        long user = UserContext.getRequired();
        if (UserContext.isAdmin()) {
            return null;
        }
        if (CommonConstant.ROLE_MERCHANT.equals(UserContext.getRole())) {
            Long merchant = accounts.findMerchant(user, UserContext.merchantBinding());
            if (merchant != null) {
                return merchant;
            }
        }
        throw new BizException(ResultCode.FORBIDDEN, "缺少已授权的商家身份");
    }

    public void requireManagement(long templateId) {
        Long merchant = issuerForManagement();
        if (merchant == null) {
            return;
        }
        Long count = templates.selectCount(new LambdaQueryWrapper<CouponTemplate>()
                .eq(CouponTemplate::getId, templateId).eq(CouponTemplate::getMerchantId, merchant));
        if (count == 0) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
    }

    public LambdaQueryWrapper<CouponTemplate> visibleTemplates() {
        UserContext.getRequired();
        var query = new LambdaQueryWrapper<CouponTemplate>();
        if (UserContext.isAdmin()) {
            return query;
        }
        if (CommonConstant.ROLE_MERCHANT.equals(UserContext.getRole())) {
            return query.eq(CouponTemplate::getMerchantId, issuerForManagement());
        }
        LocalDateTime now = LocalDateTime.now();
        return query.eq(CouponTemplate::getStatus, CouponEnums.TEMPLATE_ACTIVE)
                .le(CouponTemplate::getStartTime, now).gt(CouponTemplate::getEndTime, now);
    }

    public CouponTemplate read(long templateId) {
        return templates.selectOne(visibleTemplates().eq(CouponTemplate::getId, templateId));
    }
}
