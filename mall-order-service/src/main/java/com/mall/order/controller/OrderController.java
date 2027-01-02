package com.mall.order.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.common.idempotent.NoDuplicateSubmit;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.ConfirmedPaymentRequest;
import com.mall.order.domain.dto.LocalPayment.Receipt;
import com.mall.order.domain.dto.OrderApplyCouponDTO;
import com.mall.order.domain.dto.OrderListPage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.service.KafkaDurableOrderService;
import com.mall.order.service.OrderListService;
import com.mall.order.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Tag(name = "秒杀订单")
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;
    private final OrderListService orderListService;
    private final KafkaDurableOrderService kafkaDurableOrderService;

    public OrderController(OrderService orderService, OrderListService orderListService) {
        this(orderService, orderListService, null);
    }

    @Autowired
    public OrderController(
            OrderService orderService,
            OrderListService orderListService,
            KafkaDurableOrderService kafkaDurableOrderService) {
        this.orderService = orderService;
        this.orderListService = orderListService;
        this.kafkaDurableOrderService = kafkaDurableOrderService;
    }

    @Operation(summary = "我的订单")
    @GetMapping
    public R<OrderListPage> listMyOrders(
            @RequestParam(required = false) Integer status,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) String cursor) {
        long userId = UserContext.getRequired();
        return R.ok(orderListService.pageForUser(userId, status, limit, cursor));
    }

    @Operation(summary = "全站订单")
    @GetMapping("/admin")
    public R<OrderListPage> listAllOrders(
            @RequestParam(required = false) Integer status,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) String cursor) {
        UserContext.requireAdmin();
        return R.ok(orderListService.pageAll(status, limit, cursor));
    }

    @Operation(summary = "订单详情")
    @GetMapping("/{orderId}")
    public R<SeckillOrder> detail(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        return R.ok(orderService.findByOrderIdForUser(orderId, userId, UserContext.isAdmin()));
    }

    @Operation(summary = "订单是否存在（Feign 内部调用）")
    @GetMapping("/internal/{orderId}/exists")
    public R<Boolean> exists(@PathVariable String orderId) {
        return R.ok(orderService.exists(orderId));
    }

    @Operation(summary = "按订单号查询校验信息（Feign 内部调用）")
    @GetMapping("/internal/{orderId}")
    public R<OrderQueryResult> internalDetail(@PathVariable String orderId, @RequestParam(required = false) Long userId) {
        return R.ok(orderService.queryByOrderId(orderId, userId));
    }

    @Operation(summary = "按活动+用户查询（Feign 内部调用）")
    @GetMapping("/internal/by-activity")
    public R<OrderQueryResult> byActivity(@RequestParam Long activityId, @RequestParam Long userId,
                                          @RequestParam(required = false) String orderId) {
        return R.ok(orderService.queryResult(activityId, userId, orderId));
    }

    @GetMapping("/internal/activities/{id}/outstanding-stock-count")
    public R<Long> outstandingStockCountForCutover(@PathVariable long id) {
        return R.ok(orderService.outstandingStockCountForCutover(id));
    }

    @GetMapping("/internal/kafka-durable/receipt")
    public R<KafkaDurableReceiptView> findKafkaDurableReceipt(
            @RequestParam Long activityId,
            @RequestParam Long userId,
            @RequestParam String requestKey) {
        if (kafkaDurableOrderService == null) {
            return R.ok(null);
        }
        return R.ok(kafkaDurableOrderService.lookupByRequest(activityId, userId, requestKey));
    }

    @GetMapping("/internal/kafka-durable/activities/{id}/close-ready")
    public R<Boolean> readyToClose(@PathVariable long id, @RequestParam long sequence, @RequestParam long outstanding) {
        return R.ok(kafkaDurableOrderService != null && kafkaDurableOrderService.readyToClose(id, sequence, outstanding));
    }

    @PostMapping("/internal/kafka-durable/stock-returned")
    public R<Boolean> stockReturned(@RequestBody SeckillOrderMessage event) {
        return R.ok(kafkaDurableOrderService != null && kafkaDurableOrderService.confirmStockReturn(event));
    }

    @GetMapping("/internal/kafka-durable/activities/{id}/record-count")
    public R<Integer> kafkaDurableRecordCount(@PathVariable long id) {
        if (kafkaDurableOrderService == null) {
            return R.ok(0);
        }
        return R.ok(kafkaDurableOrderService.countRecordedForActivity(id));
    }

    @Operation(summary = "支付订单")
    @PostMapping("/{orderId}/pay")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> pay(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        orderService.pay(orderId, userId);
        return R.ok();
    }

    @Operation(summary = "确认金额支付订单")
    @PostMapping(value = "/{orderId}/pay-confirmed", params = "!receiptVersion")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> payConfirmed(
            @PathVariable String orderId,
            @RequestBody ConfirmedPaymentRequest request) {
        long userId = UserContext.getRequired();
        ConfirmedPayment confirmed = ConfirmedPayment.parse(
                request == null ? null : request.getExpectedPayAmount(),
                request == null ? null : request.getExpectedCouponId());
        orderService.payConfirmed(orderId, userId, confirmed);
        return R.ok();
    }

    @Operation(summary = "确认扣款并查询本次商户入账进度")
    @PostMapping(value = "/{orderId}/pay-confirmed", params = "receiptVersion=2")
    @NoDuplicateSubmit(unlockOnFinish = true, allowLocalInFlight = true)
    public R<Receipt> payWithReceipt(@PathVariable String orderId, @RequestBody ConfirmedPaymentRequest request) {
        long userId = UserContext.getRequired();
        ConfirmedPayment confirmed = ConfirmedPayment.parse(
                request == null ? null : request.getExpectedPayAmount(),
                request == null ? null : request.getExpectedCouponId());
        return R.ok(orderService.payWithReceipt(orderId, userId, confirmed));
    }

    @PostMapping("/{orderId}/apply-coupon")
    @NoDuplicateSubmit(
            unlockOnFinish = true,
            allowLocalInFlight = true,
            localProperty = "mall.order.coupon.local-inflight-submit")
    public R<SeckillOrder> applyCoupon(
            @PathVariable String orderId,
            @Valid @RequestBody OrderApplyCouponDTO dto) {
        long userId = UserContext.getRequired();
        return R.ok(orderService.applyCoupon(orderId, userId, dto.getUserCouponId()));
    }

    @PostMapping("/internal/{orderId}/apply-coupon")
    public R<Void> internalApplyCoupon(
            @PathVariable String orderId,
            @RequestParam Long userId,
            @RequestParam Long userCouponId) {
        orderService.applyCoupon(orderId, userId, userCouponId);
        return R.ok();
    }

    @Operation(summary = "取消订单")
    @PostMapping("/{orderId}/cancel")
    @NoDuplicateSubmit(unlockOnFinish = true)
    public R<Void> cancel(@PathVariable String orderId) {
        long userId = UserContext.getRequired();
        orderService.cancel(orderId, userId, UserContext.isAdmin());
        return R.ok();
    }
}
