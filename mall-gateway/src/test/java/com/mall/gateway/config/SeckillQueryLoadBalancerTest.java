package com.mall.gateway.config;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.cloud.client.loadbalancer.LoadBalancerProperties;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillQueryLoadBalancerTest {
    @Test
    void bothNamedChildrenInitializeWithThePlainSpringConversionService() {
        for (Class<?> config : List.of(SeckillQueryLoadBalancer.class, SeckillServiceLoadBalancer.class)) {
            String id = config == SeckillServiceLoadBalancer.class ? "mall-seckill-service" : "mall-seckill-query";
            try (var context = new AnnotationConfigApplicationContext()) {
                context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("client",
                        Map.of(LoadBalancerClientFactory.PROPERTY_NAME, id, "spring.cloud.loadbalancer.configurations", "health-check")));
                var discovery = mock(ReactiveDiscoveryClient.class);
                when(discovery.getInstances("mall-seckill-service")).thenReturn(Flux.empty());
                var factory = mock(LoadBalancerClientFactory.class);
                when(factory.getProperties(id)).thenReturn(new LoadBalancerProperties());
                context.registerBean(LoadBalancerClientFactory.class, () -> factory);
                context.registerBean(ReactiveDiscoveryClient.class, () -> discovery);
                context.registerBean(SimpleMeterRegistry.class, () -> new SimpleMeterRegistry());
                context.registerBean(WebClient.Builder.class, () -> WebClient.builder());
                context.register(config);
                context.refresh();
                assertEquals(id, context.getBean(ServiceInstanceListSupplier.class).getServiceId());
            }
        }
    }

    @Test
    void queryClientDiscoversExistingServiceAndRefreshesAfterRegistryFailure() {
        var discovery = mock(ReactiveDiscoveryClient.class);
        var first = new DefaultServiceInstance("a", "mall-seckill-service", "localhost", 33182, false);
        var next = new DefaultServiceInstance("b", "mall-seckill-service", "localhost", 33189, false);
        when(discovery.getInstances("mall-seckill-service")).thenReturn(Flux.just(first))
                .thenReturn(Flux.error(new IllegalStateException("unavailable"))).thenReturn(Flux.just(next));
        var source = SeckillQueryLoadBalancer.source(discovery);
        assertEquals("mall-seckill-query", source.getServiceId());
        var stream = source.get();
        assertEquals(List.of(first), stream.blockFirst());
        assertEquals(List.of(), stream.blockFirst());
        assertEquals(List.of(next), stream.blockFirst());
        verify(discovery, times(3)).getInstances("mall-seckill-service");
    }
}
