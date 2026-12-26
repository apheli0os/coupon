package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponIssueRequests;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletionStage;

@RestController
@RequestMapping("/api/coupon")
@ConditionalOnProperty(name = "mall.coupon.issue.async-admission", havingValue = "true")
public class CouponAsyncAdmissionController {
    private final CouponIssueRequests requests;

    public CouponAsyncAdmissionController(CouponIssueRequests requests) {
        this.requests = requests;
    }

    @PostMapping(value = "/claim/{templateId}/requests", params = "!awaitDelivery")
    public CompletionStage<R<CouponClaimReceipt>> request(@PathVariable long templateId,
            @RequestParam(defaultValue = "2") String receiptVersion, @RequestHeader("Idempotency-Key") String key) {
        if (!"2".equals(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return requests.acceptAsync(templateId, key).thenApply(R::ok);
    }
}
