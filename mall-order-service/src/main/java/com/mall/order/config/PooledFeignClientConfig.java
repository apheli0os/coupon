package com.mall.order.config;

import com.mall.common.trace.JavaHttpFeignClient;
import feign.Client;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.loadbalancer.LoadBalancerClient;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.cloud.openfeign.loadbalancer.FeignBlockingLoadBalancerClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "mall.internal.http.pooled-client", havingValue = "true")
public class PooledFeignClientConfig {

    @Bean
    @ConditionalOnBean(LoadBalancerClient.class)
    public Client feignClient(
            LoadBalancerClient loadBalancerClient,
            LoadBalancerClientFactory loadBalancerClientFactory,
            ObjectProvider<MeterRegistry> meters) {
        return new FeignBlockingLoadBalancerClient(
                new JavaHttpFeignClient(meters.getIfAvailable()),
                loadBalancerClient,
                loadBalancerClientFactory);
    }
}
