package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.service.SeckillService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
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

    @Operation(summary = "抢购并返回回执状态", description = "库存暂扣返回 HTTP 202 和 PROVISIONAL，持久受理返回 HTTP 200 和 DURABLY_ACCEPTED。"
            + "Idempotency-Key 可选，1 至 64 位字母、数字、点、下划线或短横线。同一用户和活动内使用原键查询原回执。")
    @PostMapping("/{activityId}/buy")
    public ResponseEntity<R<?>> buy(@PathVariable Long activityId,
            @RequestParam(required = false) String receiptVersion,
            @RequestHeader(name = "Idempotency-Key", required = false) String requestId) {
        if (!usesReceiptState(receiptVersion)) {
            return ResponseEntity.ok(R.ok(seckillService.seckill(activityId, requestId)));
        }
        SeckillReceipt receipt = seckillService.purchase(activityId, requestId);
        boolean pending = receipt.state() == SeckillReceipt.State.PROVISIONAL
                || receipt.state() == SeckillReceipt.State.PENDING_CONFIRMATION;
        return pending ? ResponseEntity.accepted().body(R.ok(receipt)) : ResponseEntity.ok(R.ok(receipt));
    }

    @GetMapping("/{activityId}/receipt")
    public R<?> receipt(@PathVariable Long activityId, @RequestParam(required = false) String receiptVersion,
            @RequestHeader("Idempotency-Key") String requestId) {
        return usesReceiptState(receiptVersion) ? R.ok(seckillService.lookupReceipt(activityId, requestId))
                : R.ok(seckillService.findReceipt(activityId, requestId));
    }

    private static boolean usesReceiptState(String version) {
        if ("2".equals(version)) {
            return true;
        }
        if (version == null || "1".equals(version)) {
            return false;
        }
        throw new BizException(ResultCode.PARAM_ERROR, "无效的 receiptVersion");
    }

    @Operation(summary = "轮询抢购结果")
    @GetMapping("/result")
    public R<SeckillResultVO> result(@RequestParam Long activityId, @RequestParam(required = false) String orderId) {
        return R.ok(seckillService.result(activityId, orderId));
    }
}
