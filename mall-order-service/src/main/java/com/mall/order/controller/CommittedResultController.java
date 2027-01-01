package com.mall.order.controller;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.pricing.OrderQuoteContext;
import com.mall.common.seckill.ReleaseReason;
import com.mall.order.service.OrderResultReads;
import com.mall.order.service.OrderService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

@RestController
@ConditionalOnProperty(name = "mall.order.result.await-creation", havingValue = "true")
public class CommittedResultController {
    private final OrderService orders;
    private final OrderResultReads reads;
    private final Optional<OrderQuoteContext> pricing;

    public CommittedResultController(OrderService orders, OrderResultReads reads, Optional<OrderQuoteContext> pricing) {
        this.orders = orders;
        this.reads = reads;
        this.pricing = pricing;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Result(String orderId, String receiptOrderId, ReleaseReason releaseReason, Integer orderStatus,
                         Integer stockRestored, String statusDesc, String productName, BigDecimal seckillPrice,
                         BigDecimal totalAmount, String message, String quoteContext) {
        @Override
        public String toString() {
            return "Result[orderStatus=" + orderStatus + ", releaseReason=" + releaseReason + "]";
        }
    }

    @GetMapping(value = "/api/seckill/result", params = {"orderId", "awaitCreation=true", "resultVersion=2"})
    public CompletionStage<R<Result>> result(@RequestParam long activityId, @RequestParam String orderId) {
        long buyer = UserContext.getRequired();
        if (activityId <= 0 || orderId.isBlank() || orderId.length() > 64) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        return reads.read(activityId, buyer, orderId,
                () -> R.ok(view(orders.queryResult(activityId, buyer, orderId), buyer, orderId)));
    }

    private Result view(OrderQueryResult order, long buyer, String id) {
        if (order == null) {
            return new Result(null, null, null, null, null, null, null, null, null, "暂未查到本次订单，请稍后重新查询", null);
        }
        if (id.equals(order.getReceiptOrderId()) && order.getReleaseReason() != null && order.getOrderId() == null
                && (order.getUserId() == null || order.getUserId() == buyer)) {
            String message = switch (order.getReleaseReason()) {
                case RESERVATION_EXPIRED -> "订单未生成，预占已超时释放";
                case DISPATCH_UNCONFIRMED -> "订单投递未确认，预占已释放";
            };
            return new Result(null, id, order.getReleaseReason(), null, null, null, null, null, null, message, null);
        }
        if (!id.equals(order.getOrderId()) || !Long.valueOf(buyer).equals(order.getUserId()) || order.getReleaseReason() != null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "订单查询身份不匹配");
        }
        String quote = Integer.valueOf(0).equals(order.getStatus())
                ? pricing.map(context -> context.issue(order, buyer, id)).orElse(null) : null;
        String message = Integer.valueOf(2).equals(order.getStatus()) ? "订单已取消" : "订单已生成";
        return new Result(id, null, null, order.getStatus(), order.getStockRestored(), order.getStatusDesc(), order.getProductName(),
                order.getTotalAmount(), order.getTotalAmount(), message, quote);
    }
}
