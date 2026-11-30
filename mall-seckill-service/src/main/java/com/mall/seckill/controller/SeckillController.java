package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.service.SeckillService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Tag(name = "秒杀抢购")
@RestController
@RequestMapping("/api/seckill")
@RequiredArgsConstructor
public class SeckillController {

    private final SeckillService seckillService;

    @Operation(summary = "抢购并获取异步订单回执", description = "Idempotency-Key 可选，1 至 64 位字母、数字、点、下划线或短横线。"
            + "同一登录用户和活动内，首次预占至活动结束后七天重试可取原回执，精确结果按回执查询。取消或释放后重新购买需换键。")
    @PostMapping("/{activityId}/buy")
    public R<String> buy(@PathVariable Long activityId, @RequestHeader(name = "Idempotency-Key", required = false) String requestId) {
        return R.ok(seckillService.seckill(activityId, requestId));
    }

    @GetMapping("/{activityId}/receipt")
    public R<String> receipt(@PathVariable Long activityId, @RequestHeader("Idempotency-Key") String requestId) {
        return R.ok(seckillService.findReceipt(activityId, requestId));
    }

    @Operation(summary = "轮询抢购结果")
    @GetMapping("/result")
    public R<SeckillResultVO> result(@RequestParam Long activityId, @RequestParam(required = false) String orderId) {
        return R.ok(seckillService.result(activityId, orderId));
    }
}
