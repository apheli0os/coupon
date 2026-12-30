package com.mall.coupon.service;

import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.mapper.CouponCreditNoticeMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@ConditionalOnProperty(name = "mall.coupon.issue.credited-events.enabled", havingValue = "true")
public class CouponCreditService {
    private final CouponCreditNoticeMapper notices;

    public CouponCreditService(CouponCreditNoticeMapper notices) {
        this.notices = notices;
    }

    public record Notice(String claimId, String templateId) { }

    public List<Notice> inbox(long before, int limit) {
        long buyer = UserContext.getRequired();
        if (before <= 0 || limit < 1 || limit > 100) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return notices.inbox(buyer, before, limit).stream()
                .map(r -> new Notice(Long.toString(r.claimId()), Long.toString(r.templateId()))).toList();
    }

    public long credited(long templateId) {
        UserContext.requireAdmin();
        if (templateId <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return notices.credited(templateId);
    }
}
