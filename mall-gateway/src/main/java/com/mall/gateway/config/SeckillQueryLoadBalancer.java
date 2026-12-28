package com.mall.gateway.config;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;

public class SeckillQueryLoadBalancer {
    public static final String CLIENT = "mall-seckill-query";

    public static final class NoReadyInstance extends NotFoundException {
        private static final long serialVersionUID = 1L;

        NoReadyInstance() {
            super("No healthy order query instance");
        }
    }

    @Bean
    ServiceInstanceListSupplier queryInstances(ConfigurableApplicationContext context, ReactiveDiscoveryClient discovery,
            MeterRegistry registry, @Value("${mall.gateway.seckill.empty-list-wait-ms:2250}") long waitMillis,
            @Value("${mall.gateway.seckill.isolate-query-discovery:false}") boolean isolate) {
        var health = ServiceInstanceListSupplier.builder().withBase(source(discovery)).withHealthChecks().build(context);
        return new AwaitHealthyInstance(health, Duration.ofMillis(waitMillis), registry, isolate);
    }

    static ServiceInstanceListSupplier source(ReactiveDiscoveryClient discovery) {
        return new ServiceInstanceListSupplier() {
            @Override
            public String getServiceId() {
                return CLIENT;
            }

            @Override
            public Flux<List<ServiceInstance>> get() {
                return Flux.defer(() -> discovery.getInstances(SeckillServiceLoadBalancer.SERVICE).collectList())
                        .timeout(Duration.ofSeconds(3))
                        .onErrorReturn(List.of());
            }
        };
    }
}
