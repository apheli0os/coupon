package com.mall.coupon.domain.model;

import java.time.LocalDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public record CouponExpirationCursor(LocalDateTime expireTime, long id, List<Long> seenUsers) {

    public static CouponExpirationCursor afterPage(List<CouponExpirationCandidate> page, CouponExpirationCursor previous) {
        var last = page.get(page.size() - 1);
        Set<Long> seenUsers = new LinkedHashSet<>();
        if (previous != null && previous.id() == last.id() && previous.expireTime().equals(last.expireTime())) {
            seenUsers.addAll(previous.seenUsers());
        }
        for (var candidate : page) {
            if (candidate.id() == last.id() && candidate.expireTime().equals(last.expireTime())) {
                seenUsers.add(candidate.userId());
            }
        }
        return new CouponExpirationCursor(last.expireTime(), last.id(), List.copyOf(seenUsers));
    }
}
