package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.coupon.service.CouponCreditService;
import com.mall.coupon.service.CouponCreditService.Notice;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/coupon/credits")
@ConditionalOnProperty(name = "mall.coupon.issue.credited-events.enabled", havingValue = "true")
public class CouponCreditController {
    private final CouponCreditService credits;

    public CouponCreditController(CouponCreditService credits) {
        this.credits = credits;
    }

    @GetMapping
    public R<List<Notice>> inbox(@RequestParam(defaultValue = "9223372036854775807") long before,
                                 @RequestParam(defaultValue = "20") int limit) {
        return R.ok(credits.inbox(before, limit));
    }

    @GetMapping("/templates/{templateId}/count")
    public R<Long> count(@PathVariable long templateId) {
        return R.ok(credits.credited(templateId));
    }
}
