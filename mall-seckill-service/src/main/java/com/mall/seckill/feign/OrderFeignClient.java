package com.mall.seckill.feign;

import com.mall.common.R;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.feign.fallback.OrderFeignClientFallbackFactory;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

/** 查询异步下单结果 */
@FeignClient(name = "mall-order-service", path = "/api/orders",
        fallbackFactory = OrderFeignClientFallbackFactory.class)
public interface OrderFeignClient {
    @GetMapping("/internal/activities/{id}/outstanding-stock-count")
    R<Long> outstandingStockCountForCutover(@PathVariable("id") long id);

    @GetMapping("/internal/by-activity")
    R<OrderQueryResult> findByActivity(@RequestParam("activityId") Long activityId,
                                       @RequestParam("userId") Long userId,
                                       @RequestParam(value = "orderId", required = false) String orderId);

    @GetMapping("/internal/kafka-durable/receipt")
    R<KafkaDurableReceiptView> findKafkaDurableReceipt(@RequestParam("activityId") Long activityId,
                                                       @RequestParam("userId") Long userId,
                                                       @RequestParam("requestKey") String requestKey);

    @GetMapping("/internal/kafka-durable/activities/{id}/close-ready")
    R<Boolean> readyToClose(@PathVariable("id") long id, @RequestParam("sequence") long sequence,
                            @RequestParam("outstanding") long outstanding);

    @PostMapping("/internal/kafka-durable/stock-returned")
    R<Boolean> stockReturned(@RequestBody SeckillOrderMessage event);

    @GetMapping("/internal/kafka-durable/activities/{id}/record-count")
    R<Integer> kafkaDurableRecordCount(@PathVariable("id") long id);
}
