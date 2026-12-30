package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponDeliverySignals;
import com.mall.coupon.service.impl.CouponIssueRequests;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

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

    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = CouponController.CouponReceiptResponse.class)))
    @PostMapping(value = "/claim/{templateId}/requests", params = "awaitDelivery=true")
    public Object request(
            @PathVariable long templateId, @RequestParam(defaultValue = "2") String receiptVersion,
            @RequestHeader("Idempotency-Key") String key) {
        if (!"2".equals(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        long buyer = UserContext.getRequired();
        long started = System.nanoTime();
        if (requests.asynchronous()) {
            return requests.acceptAsync(templateId, key)
                    .thenCompose(receipt -> signals.awaitSince(templateId, buyer, receipt, started))
                    .thenApply(R::ok);
        }
        CouponClaimReceipt receipt = requests.accept(templateId, key);
        var delivery = signals.awaitSince(templateId, buyer, receipt, started).toCompletableFuture();
        if (delivery.isDone() && !delivery.isCompletedExceptionally()) {
            CouponClaimReceipt ready = delivery.getNow(null);
            if (ready.state() == CouponClaimReceipt.State.DELIVERED) {
                return R.ok(ready);
            }
        }
        return delivery.thenApply(R::ok);
    }
}
