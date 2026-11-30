package com.mall.order.controller;

import com.mall.common.R;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.order.service.CouponExperimentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class CouponExperimentController {

    private final CouponExperimentService experiments;

    @PutMapping("/admin/experiments/{id}")
    public R<CouponExperimentService.Campaign> open(@PathVariable UUID id, @Valid @RequestBody CouponExperimentService.Policy policy) {
        UserContext.requireAdmin();
        return R.ok(experiments.open(id, policy));
    }

    @PostMapping("/experiments/assignment")
    public R<CouponExperimentService.Assignment> assignment() {
        long userId = UserContext.getRequired();
        return R.ok(CommonConstant.ROLE_USER.equals(UserContext.getRole()) ? experiments.assign(userId) : null);
    }

    @PutMapping("/experiments/{id}/exposure")
    public R<Void> exposure(@PathVariable UUID id) {
        experiments.expose(id, UserContext.getRequired());
        return R.ok();
    }
}
