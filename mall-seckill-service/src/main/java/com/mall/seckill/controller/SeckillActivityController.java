package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillActivityPage;
import com.mall.seckill.domain.vo.SeckillActivityCounts;
import com.mall.seckill.service.LegacyActivityList;
import com.mall.seckill.service.SeckillActivityService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.List;

@Tag(name = "秒杀活动管理")
@RestController
@RequestMapping("/api/seckill/activities")
@RequiredArgsConstructor
public class SeckillActivityController {

    private final SeckillActivityService activityService;
    private final LegacyActivityList legacyList;

    @Operation(summary = "创建秒杀活动（管理员）")
    @PostMapping
    @NoDuplicateSubmit(lockSeconds = 3)
    public R<Long> create(@Valid @RequestBody SeckillActivityCreateDTO dto) {
        UserContext.requireAdmin();
        return R.ok(activityService.create(dto));
    }

    @Operation(summary = "发布活动（库存预热，管理员）")
    @PostMapping("/{id}/publish")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> publish(@PathVariable Long id) {
        UserContext.requireAdmin();
        activityService.publish(id);
        return R.ok();
    }

    @Operation(summary = "活动详情")
    @GetMapping("/{id}")
    public R<SeckillActivity> detail(@PathVariable Long id) {
        return R.ok(activityService.getDetail(id));
    }

    @Operation(summary = "完整活动列表", deprecated = true, description = "新客户端请使用 /api/seckill/activities/page")
    @ApiResponse(responseCode = "200", content = @Content(schema = @Schema(implementation = LegacyActivityResponse.class)))
    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public void list(HttpServletResponse response) throws IOException {
        response.setHeader("Link", "</api/seckill/activities/page>; rel=\"successor-version\"");
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        legacyList.transfer(response.getOutputStream(), response::setContentLengthLong);
    }

    static final class LegacyActivityResponse extends R<List<SeckillActivity>> {
        private static final long serialVersionUID = 1L;
    }

    @GetMapping("/page")
    public R<SeckillActivityPage> page(@RequestParam(defaultValue = "false") boolean activeOnly,
            @RequestParam(required = false) Long beforeId) {
        return R.ok(activityService.page(activeOnly, beforeId));
    }

    @GetMapping("/counts")
    public R<SeckillActivityCounts> counts() {
        return R.ok(activityService.counts());
    }
}
