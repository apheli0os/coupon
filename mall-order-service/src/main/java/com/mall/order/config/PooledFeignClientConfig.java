package com.mall.order.config;

import com.mall.common.trace.JavaHttpFeignClient;
import feign.Client;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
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
    public Client feignClient(
            ObjectProvider<LoadBalancerClient> loadBalancerClient,
            ObjectProvider<LoadBalancerClientFactory> loadBalancerClientFactory,
            ObjectProvider<MeterRegistry> meters) {
        Client delegate = new JavaHttpFeignClient(meters.getIfAvailable());
        LoadBalancerClient lb = loadBalancerClient.getIfAvailable();
        LoadBalancerClientFactory factory = loadBalancerClientFactory.getIfAvailable();
        if (lb != null && factory != null) {
            return new FeignBlockingLoadBalancerClient(delegate, lb, factory);
        }
        return delegate;
    }
}
