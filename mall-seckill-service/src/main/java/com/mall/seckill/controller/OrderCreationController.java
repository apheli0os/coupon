package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.service.OrderCreationSignals;
import com.mall.seckill.service.SeckillService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletionStage;

@RestController
@RequestMapping("/api/seckill")
@RequiredArgsConstructor
@ConditionalOnProperty(name = "mall.seckill.result.await-creation", havingValue = "true")
public class OrderCreationController {
    private final SeckillService service;
    private final OrderCreationSignals signals;

    @GetMapping(value = "/result", params = {"orderId", "awaitCreation=true"})
    public CompletionStage<R<SeckillResultVO>> result(@RequestParam long activityId, @RequestParam String orderId) {
        long buyer = UserContext.getRequired();
        var query = service.prepareResult(activityId, orderId);
        return signals.read(activityId, buyer, orderId, () -> R.ok(query.get()));
    }
}
