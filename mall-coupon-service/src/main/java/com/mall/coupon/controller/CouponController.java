package com.mall.coupon.controller;

import com.mall.common.PageResult;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.coupon.domain.dto.CouponQuoteRequestDTO;
import com.mall.coupon.domain.dto.CouponQuoteResponseDTO;
import com.mall.coupon.domain.dto.CouponUseDTO;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.CouponService;
import com.mall.coupon.service.impl.CouponIssueExpediteService;
import com.mall.coupon.service.impl.CouponIssueRequests;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@Tag(name = "用户优惠券")
@RestController
@RequestMapping("/api/coupon")
public class CouponController {

    private final CouponService couponService;
    private final CouponIssueRequests requests;
    private final CouponIssueExpediteService expediteService;

    @Autowired
    public CouponController(CouponService couponService, CouponIssueRequests requests,
                            CouponIssueExpediteService expediteService) {
        this.couponService = couponService;
        this.requests = requests;
        this.expediteService = expediteService;
    }

    public CouponController(CouponService couponService, CouponIssueRequests requests) {
        this(couponService, requests, null);
    }

    @Operation(summary = "领取优惠券")
    @PostMapping("/claim/{templateId}")
    public R<?> claim(@PathVariable Long templateId,
                      @RequestParam(required = false) String receiptVersion,
                      @RequestHeader(value = "Idempotency-Key", required = false) String key) {
        boolean versioned = versioned(receiptVersion);
        if (!versioned && key == null) {
            couponService.claim(templateId);
            return R.ok();
        }
        if (!versioned) {
            requests.requireVersionedForRedis(templateId);
        }
        var receipt = requests.accept(templateId, key);
        if (!versioned && receipt != null && receipt.state() != CouponClaimReceipt.State.DELIVERED) {
            requests.requireVersionedForRedis(templateId);
        }
        return versioned ? R.ok(receipt) : R.ok();
    }

    @PostMapping("/claim/{templateId}/requests")
    public R<CouponClaimReceipt> requestCoupon(@PathVariable Long templateId,
            @RequestParam(defaultValue = "2") String receiptVersion, @RequestHeader("Idempotency-Key") String key) {
        if (!versioned(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return R.ok(requests.accept(templateId, key));
    }

    @GetMapping("/claim/{templateId}/receipt")
    public R<CouponClaimReceipt> claimReceipt(@PathVariable Long templateId,
            @RequestParam(defaultValue = "2") String receiptVersion, @RequestHeader("Idempotency-Key") String key) {
        if (!versioned(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return R.ok(requests.lookup(templateId, key));
    }

    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = CouponReceiptResponse.class)))
    @PostMapping(value = "/claim/{templateId}/expedite", params = "preferReceipt=true")
    public Object expediteIfPending(@PathVariable Long templateId,
            @RequestParam("orderId") String orderId,
            @RequestHeader("Idempotency-Key") String key) {
        if (expediteService == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR);
        }
        var receipt = expediteService.expediteIfPendingAsync(templateId, key, orderId);
        return receipt.isDone() ? R.ok(receipt.getNow(null)) : receipt.thenApply(R::ok);
    }

    static final class CouponReceiptResponse extends R<CouponClaimReceipt> {
        private static final long serialVersionUID = 1L;
    }

    @PostMapping("/claim/{templateId}/expedite")
    public R<CouponClaimReceipt> expedite(@PathVariable Long templateId,
            @RequestParam("orderId") String orderId,
            @RequestHeader("Idempotency-Key") String key) {
        if (expediteService == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR);
        }
        return R.ok(expediteService.expedite(templateId, key, orderId));
    }

    private static boolean versioned(String version) {
        if ("2".equals(version)) {
            return true;
        }
        if (version == null || "1".equals(version)) {
            return false;
        }
        throw new BizException(ResultCode.PARAM_ERROR);
    }

    @Operation(summary = "我的优惠券")
    @GetMapping("/my")
    public R<List<UserCoupon>> myCoupons(@RequestParam(required = false) Integer status) {
        return R.ok(couponService.listMyCoupons(status));
    }

    @GetMapping("/my/page")
    public R<PageResult<UserCoupon>> pageMyCoupons(
            @RequestParam(defaultValue = "1") long pageNum,
            @RequestParam(defaultValue = "20") long pageSize,
            @RequestParam(required = false) Integer status) {
        return R.ok(couponService.pageMyCoupons(pageNum, pageSize, status));
    }

    @PostMapping("/quote")
    public R<CouponQuoteResponseDTO> quote(@Valid @RequestBody CouponQuoteRequestDTO dto) {
        return R.ok(couponService.quoteCoupons(dto));
    }

    @Operation(summary = "核销优惠券")
    @PostMapping("/use")
    public R<Void> use(@Valid @RequestBody CouponUseDTO dto) {
        couponService.useCoupon(dto);
        return R.ok();
    }
}
