package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.mapper.CouponCreditNoticeMapper;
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
    private final CouponCreditNoticeMapper notices;

    public CouponCreditController(CouponCreditNoticeMapper notices) {
        this.notices = notices;
    }

    public record Notice(String claimId, String templateId) { }

    @GetMapping
    public R<List<Notice>> inbox(@RequestParam(defaultValue = "9223372036854775807") long before,
                                 @RequestParam(defaultValue = "20") int limit) {
        long buyer = UserContext.getRequired();
        if (before <= 0 || limit < 1 || limit > 100) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        var rows = notices.inbox(buyer, before, limit);
        return R.ok(rows.stream().map(r -> new Notice(Long.toString(r.claimId()), Long.toString(r.templateId()))).toList());
    }

    @GetMapping("/templates/{templateId}/count")
    public R<Long> count(@PathVariable long templateId) {
        UserContext.requireAdmin();
        if (templateId <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return R.ok(notices.credited(templateId));
    }
}
