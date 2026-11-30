package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.LegacyAdmissionCutover;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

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
