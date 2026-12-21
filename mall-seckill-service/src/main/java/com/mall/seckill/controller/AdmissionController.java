package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.LegacyStockReturn;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.LegacyAdmissionCutover;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/seckill/admissions")
@RequiredArgsConstructor
public class AdmissionController {
    private final AdmissionInventory admissions;
    private final LegacyAdmissionCutover cutover;

    @PostMapping("/{activityId}/migrate")
    public R<Void> migrate(@PathVariable long activityId) {
        UserContext.requireAdmin();
        cutover.migrate(activityId);
        return R.ok();
    }

    @PostMapping("/{activityId}/archive-legacy-requests")
    public R<Integer> archive(@PathVariable long activityId) {
        UserContext.requireAdmin();
        return R.ok(cutover.backfillRequests(activityId));
    }

    @PostMapping("/internal/owners")
    public R<List<AdmissionOwner>> owners(@RequestBody List<String> orders) {
        return R.ok(admissions.owners(orders));
    }

    @PostMapping("/internal/{activityId}/release-batch")
    public R<List<String>> releaseBatch(@PathVariable long activityId, @RequestBody List<AdmissionOwner> requests) {
        return R.ok(admissions.releaseBatch(activityId, requests));
    }

    @PostMapping("/internal/{activityId}/release-legacy-batch")
    public R<List<String>> releaseLegacyBatch(@PathVariable long activityId, @RequestBody List<LegacyStockReturn> requests) {
        return R.ok(admissions.releaseLegacyBatch(activityId, requests));
    }

    @PostMapping("/internal/{activityId}/release")
    public R<Boolean> release(@PathVariable long activityId, @RequestParam long userId, @RequestParam String orderId) {
        return R.ok(admissions.release(activityId, userId, orderId));
    }

    @PostMapping("/internal/{activityId}/release-legacy")
    public R<Boolean> releaseLegacy(@PathVariable long activityId, @RequestParam long userId,
                                    @RequestParam String orderId, @RequestParam int bucket) {
        return R.ok(admissions.releaseLegacy(activityId, userId, orderId, bucket));
    }

    @PostMapping("/{activityId}/recover")
    public R<Void> recover(@PathVariable long activityId) {
        UserContext.requireAdmin();
        admissions.recover(activityId);
        return R.ok();
    }
}
