package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponDeliverySignals;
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
@ConditionalOnProperty(name = "mall.coupon.issue.await-delivery", havingValue = "true")
public class CouponDeliveryController {
    private final CouponIssueRequests requests;
    private final CouponDeliverySignals signals;

    public CouponDeliveryController(CouponIssueRequests requests, CouponDeliverySignals signals) {
        this.requests = requests;
        this.signals = signals;
    }

    @PostMapping(value = "/claim/{templateId}/requests", params = "awaitDelivery=true")
    public CompletionStage<R<CouponClaimReceipt>> request(
            @PathVariable long templateId, @RequestParam(defaultValue = "2") String receiptVersion,
            @RequestHeader("Idempotency-Key") String key) {
        if (!"2".equals(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        long buyer = UserContext.getRequired();
        long started = System.nanoTime();
        if (requests.asynchronous()) {
            return requests.acceptAsync(templateId, key)
                    .thenCompose(receipt -> signals.await(templateId, buyer, receipt, System.nanoTime() - started))
                    .thenApply(R::ok);
        }
        CouponClaimReceipt receipt = requests.accept(templateId, key);
        return signals.await(templateId, buyer, receipt, System.nanoTime() - started).thenApply(R::ok);
    }
}
