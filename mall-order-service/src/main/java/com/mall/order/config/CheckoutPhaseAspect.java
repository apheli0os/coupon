package com.mall.order.config;

import com.mall.order.config.CheckoutPhaseTracker.Kind;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

@Aspect
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public final class CheckoutPhaseAspect {

    private final CheckoutPhaseTracker tracker;

    public CheckoutPhaseAspect(CheckoutPhaseTracker tracker) {
        this.tracker = tracker;
    }

    @Around("execution(* com.mall.order.controller.OrderController.payWithReceipt(..))")
    public Object aroundPayController(ProceedingJoinPoint pjp) throws Throwable {
        return aroundController(Kind.PAY, pjp);
    }

    @Around("execution(* com.mall.order.service.LocalPayments.payWithReceipt(..))")
    public Object aroundPayService(ProceedingJoinPoint pjp) throws Throwable {
        if (tracker.active() == null) {
            return pjp.proceed();
        }
        Object[] args = pjp.getArgs();
        if (args.length >= 2 && args[0] instanceof String orderId && args[1] instanceof Long userId) {
            tracker.onPayServiceStart(orderId, userId);
        }
        Object result = pjp.proceed();
        tracker.onServiceEnd(Kind.PAY);
        return result;
    }

    @Around("execution(* com.mall.order.controller.OrderController.applyCoupon(..))")
    public Object aroundBindController(ProceedingJoinPoint pjp) throws Throwable {
        return aroundController(Kind.BIND, pjp);
    }

    @Around("execution(* com.mall.order.service.OrderService.applyCoupon(..))")
    public Object aroundBindService(ProceedingJoinPoint pjp) throws Throwable {
        if (tracker.active() == null) {
            return pjp.proceed();
        }
        tracker.onServiceStart(Kind.BIND);
        Object result = pjp.proceed();
        tracker.onServiceEnd(Kind.BIND);
        return result;
    }

    @Around("execution(* com.mall.order.feign.CouponFeignClient.lockCoupon(..))")
    public Object aroundBindLockRpc(ProceedingJoinPoint pjp) throws Throwable {
        if (tracker.active() == null) {
            return pjp.proceed();
        }
        tracker.onBindRpcStart();
        try {
            return pjp.proceed();
        } finally {
            tracker.onBindRpcEnd();
        }
    }

    private Object aroundController(Kind kind, ProceedingJoinPoint pjp) throws Throwable {
        if (tracker.active() == null) {
            return pjp.proceed();
        }
        tracker.onControllerStart(kind);
        Object result = pjp.proceed();
        tracker.onControllerEnd(kind, result);
        return result;
    }
}
