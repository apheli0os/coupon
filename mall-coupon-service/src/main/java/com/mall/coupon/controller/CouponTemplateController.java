package com.mall.coupon.controller;

import com.mall.common.PageResult;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplateIncreaseStockDTO;
import com.mall.coupon.domain.dto.CouponTemplatePageQueryDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.service.CouponStockOperations;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.CouponTemplateAuditService;
import com.mall.coupon.service.CouponMerchantAccess;
import com.mall.coupon.job.CouponStockReconcileJob;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@Tag(name = "优惠券模板管理")
@RestController
@RequestMapping("/api/coupon/templates")
@RequiredArgsConstructor
public class CouponTemplateController {

    private final CouponTemplateService templateService;
    private final CouponStockReconcileJob reconciliation;
    private final CouponTemplateAuditService audit;
    private final CouponMerchantAccess access;

    @Operation(summary = "创建券模板（管理员）")
    @PostMapping
    @NoDuplicateSubmit(lockSeconds = 3)
    public R<Long> create(@Valid @RequestBody CouponTemplateCreateDTO dto) {
        return R.ok(templateService.create(dto, access.issuerForManagement()));
    }

    @Operation(summary = "发布活动（预热库存，管理员）")
    @PostMapping("/{id}/publish")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> publish(@PathVariable Long id) {
        access.requireManagement(id);
        templateService.publish(id);
        return R.ok();
    }

    @Operation(summary = "通过 Idempotency-Key 增发券库存或查询原始操作回执")
    @PostMapping("/{id}/stock-operations")
    public R<?> stockOperation(@PathVariable Long id, @Valid @RequestBody CouponTemplateIncreaseStockDTO dto,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @RequestParam(required = false) String receiptVersion) {
        if (receiptVersion != null && !"2".equals(receiptVersion)) {
            access.requireManagement(id);
            throw new BizException(ResultCode.PARAM_ERROR, "无效的 receiptVersion");
        }
        return increaseStock(id, dto, key, "2");
    }

    @Operation(summary = "增发券库存，receiptVersion=2 时使用 Idempotency-Key 查询原始增发回执")
    @PostMapping("/{id}/increase-stock")
    public R<?> increaseStock(@PathVariable Long id, @Valid @RequestBody CouponTemplateIncreaseStockDTO dto,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @RequestParam(required = false) String receiptVersion) {
        if (key == null && (receiptVersion == null || "1".equals(receiptVersion))) {
            return increaseStock(id, dto);
        }
        access.requireManagement(id);
        if (receiptVersion != null && !"1".equals(receiptVersion) && !"2".equals(receiptVersion)) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的 receiptVersion");
        }
        CouponStockOperations.requireRequestKey(key);
        var receipt = templateService.increaseStock(id, dto.getDelta(), key);
        return "2".equals(receiptVersion) ? R.ok(receipt) : R.ok();
    }

    public R<Void> increaseStock(Long id, CouponTemplateIncreaseStockDTO dto) {
        access.requireManagement(id);
        templateService.increaseStock(id, dto.getDelta());
        return R.ok();
    }

    @PostMapping("/{id}/recover-stock")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Long> recoverStock(@PathVariable Long id) {
        UserContext.requireAdmin();
        long restored = reconciliation.prepareReviewedStock(id);
        audit.record(id, "RECOVER_STOCK", "remain=" + restored);
        return R.ok(restored);
    }

    @PostMapping("/{id}/terminate")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> terminate(@PathVariable Long id) {
        access.requireManagement(id);
        templateService.terminate(id);
        return R.ok();
    }

    @GetMapping("/{id}/audits")
    public R<List<CouponTemplateAuditLog>> audits(@PathVariable Long id) {
        access.requireManagement(id);
        return R.ok(templateService.listAudits(id));
    }

    @GetMapping("/page")
    public R<PageResult<CouponTemplate>> page(CouponTemplatePageQueryDTO query) {
        return R.ok(templateService.pageQuery(query));
    }

    @Operation(summary = "查询模板详情")
    @GetMapping("/{id}")
    public R<CouponTemplate> detail(@PathVariable Long id) {
        return R.ok(access.read(id));
    }

    @Operation(summary = "模板列表")
    @GetMapping
    public R<List<CouponTemplate>> list() {
        return R.ok(templateService.listAll());
    }

    @PostMapping("/merchant-accounts/{userId}/{merchantId}/credentials")
    public ResponseEntity<R<String>> bindMerchant(@PathVariable long userId, @PathVariable long merchantId) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(R.ok(access.bind(userId, merchantId)));
    }
}
