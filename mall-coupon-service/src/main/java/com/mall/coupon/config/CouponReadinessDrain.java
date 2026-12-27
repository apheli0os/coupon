package com.mall.coupon.config;

import com.mall.common.config.ServiceReadinessDrain;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "mall.coupon.readiness-drain-ms")
public final class CouponReadinessDrain implements ApplicationListener<ContextClosedEvent>, Ordered {
    private final ServiceReadinessDrain drain;

    @Autowired
    public CouponReadinessDrain(ApplicationContext context, @Value("${mall.coupon.readiness-drain-ms}") long delay) {
        this(context, delay, Thread::sleep);
    }

    CouponReadinessDrain(ApplicationContext context, long delay, ServiceReadinessDrain.Pause pause) {
        drain = new ServiceReadinessDrain(context, delay, pause);
    }

    @Override
    public int getOrder() {
        return drain.getOrder();
    }

    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        drain.onApplicationEvent(event);
    }
}
