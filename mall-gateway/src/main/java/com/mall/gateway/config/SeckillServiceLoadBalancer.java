package com.mall.gateway.config;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.time.Duration;

public class SeckillServiceLoadBalancer {
    public static final String SERVICE = "mall-seckill-service";

    @Bean
    @ConditionalOnProperty(name = "spring.cloud.loadbalancer.configurations", havingValue = "health-check")
    ServiceInstanceListSupplier seckillInstances(ConfigurableApplicationContext context, MeterRegistry registry,
            @Value("${mall.gateway.seckill.empty-list-wait-ms:2250}") long waitMillis) {
        var health = ServiceInstanceListSupplier.builder().withDiscoveryClient().withHealthChecks().build(context);
        return new AwaitHealthyInstance(health, Duration.ofMillis(waitMillis), registry);
    }
}
