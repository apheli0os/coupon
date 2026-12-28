package com.mall.order.config;

import com.mall.order.service.OrderDbCategory;
import com.mall.order.service.OrderDbContext;
import com.mall.order.service.OrderDbContext.PaymentPhase;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

@Aspect
@Order(Ordered.HIGHEST_PRECEDENCE)
public final class OrderDbCategoryAspect {

    private final OrderDbContext context;

    public OrderDbCategoryAspect(OrderDbContext context) {
        this.context = context;
    }

    @Around("execution(* com.mall.order.service.KafkaDurableOrderService.tryCreateBatch(..))"
            + " || execution(* com.mall.order.service.KafkaDurableOrderService.consume(..))"
            + " || execution(* com.mall.order.service.OrderService.createSeckillOrder*(..))"
            + " || execution(* com.mall.order.service.OrderService.createDurableSeckillOrders(..))")
    public Object aroundCreate(ProceedingJoinPoint pjp) throws Throwable {
        return context.call(OrderDbCategory.CREATE, pjp::proceed);
    }

    @Around("execution(* com.mall.order.service.KafkaDurableOrderService.lookupByRequest(..))"
            + " || execution(* com.mall.order.service.KafkaDurableOrderService.countRecordedForActivity(..))"
            + " || execution(* com.mall.order.service.OrderListService.page*(..))"
            + " || execution(* com.mall.order.service.OrderService.find*(..))"
            + " || execution(* com.mall.order.service.OrderService.query*(..))"
            + " || execution(* com.mall.order.service.OrderService.exists(..))"
            + " || execution(* com.mall.order.service.OrderService.outstandingStockCountForCutover(..))"
            + " || execution(* com.mall.order.service.LocalPayments.detail(..))"
            + " || execution(* com.mall.order.service.LocalPaymentTransactions.detailInSnapshot(..))"
            + " || execution(* com.mall.order.service.LocalPayments.statement(..))")
    public Object aroundRead(ProceedingJoinPoint pjp) throws Throwable {
        return context.call(OrderDbCategory.READ, pjp::proceed);
    }

    @Around("execution(* com.mall.order.service.OrderService.applyCoupon(..))")
    public Object aroundApply(ProceedingJoinPoint pjp) throws Throwable {
        return context.call(OrderDbCategory.APPLY, pjp::proceed);
    }

    @Around("execution(* com.mall.order.service.OrderService.pay(..))"
            + " || execution(* com.mall.order.service.OrderService.payConfirmed(..))"
            + " || execution(* com.mall.order.service.OrderService.payWithReceipt(..))"
            + " || execution(* com.mall.order.service.LocalPayments.pay(..))"
            + " || execution(* com.mall.order.service.LocalPayments.payConfirmed(..))"
            + " || execution(* com.mall.order.service.LocalPayments.payWithReceipt(..))"
            + " || execution(* com.mall.order.service.LocalPayments.deliver(..))"
            + " || execution(* com.mall.order.service.LocalPayments.refund(..))"
            + " || (execution(* com.mall.order.service.LocalPaymentTransactions.*(..))"
            + " && !execution(* com.mall.order.service.LocalPaymentTransactions.detailInSnapshot(..)))")
    public Object aroundPay(ProceedingJoinPoint pjp) throws Throwable {
        PaymentPhase phase = switch (pjp.getSignature().getName()) {
            case "capture", "captureConfirmed", "captureForDelivery", "tryConfirmedCapture" -> PaymentPhase.CAPTURE;
            case "captureBatch", "captureConfirmedBatch", "captureForDeliveryBatch", "tryConfirmedCaptureBatch" -> PaymentPhase.CAPTURE_BATCH;
            case "apply", "postCapturedBatch" -> PaymentPhase.APPLY;
            case "requestRefund" -> PaymentPhase.REQUEST_REFUND;
            case "refundAtChannel" -> PaymentPhase.REFUND_CHANNEL;
            default -> PaymentPhase.OTHER;
        };
        return context.payment(phase, pjp::proceed);
    }
}
