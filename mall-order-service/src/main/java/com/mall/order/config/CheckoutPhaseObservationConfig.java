package com.mall.order.config;

import com.mall.order.service.MerchantPostingObserver;
import com.mall.order.service.MerchantPostingObserver.Point;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "mall.order.checkout-observation.enabled", havingValue = "true")
public class CheckoutPhaseObservationConfig {

    @Bean
    public CheckoutPhaseTracker checkoutPhaseTracker(MeterRegistry registry) {
        return new CheckoutPhaseTracker(registry);
    }

    @Bean
    public CheckoutPhaseFilter checkoutPhaseFilter(CheckoutPhaseTracker tracker) {
        return new CheckoutPhaseFilter(tracker);
    }

    @Bean
    public CheckoutPhaseAspect checkoutPhaseAspect(CheckoutPhaseTracker tracker) {
        return new CheckoutPhaseAspect(tracker);
    }

    @Bean
    @ConditionalOnMissingBean(MerchantPostingObserver.class)
    public MerchantPostingObserver checkoutPhasePostingObserver(CheckoutPhaseTracker tracker) {
        return (delivery, point, nanos) -> {
            if (point == Point.ENQUEUED) {
                tracker.onPayPublishMark(delivery);
            }
        };
    }
}
