package com.mall.coupon.domain.model;

import java.time.LocalDateTime;

public record CouponExpirationCandidate(LocalDateTime expireTime, long id, long userId) {

    public CouponExpirationCandidate(String storedExpireTime, long id, long userId) {
        this(LocalDateTime.parse(storedExpireTime.replace(' ', 'T')), id, userId);
    }
}
