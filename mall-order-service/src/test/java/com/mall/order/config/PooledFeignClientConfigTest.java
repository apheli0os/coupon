package com.mall.order.config;

import com.mall.common.trace.JavaHttpFeignClient;
import feign.Client;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.client.loadbalancer.LoadBalancerClient;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.cloud.openfeign.loadbalancer.FeignBlockingLoadBalancerClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class PooledFeignClientConfigTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(PooledFeignClientConfig.class)
            .withBean(LoadBalancerClient.class, () -> mock(LoadBalancerClient.class))
            .withBean(LoadBalancerClientFactory.class, () -> mock(LoadBalancerClientFactory.class))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new);

    @Test
    void doesNotRegisterPooledClientByDefault() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(Client.class);
        });
    }

    @Test
    void wrapsJavaHttpFeignClientInsideLoadBalancerClientWhenEnabled() {
        runner.withPropertyValues("mall.internal.http.pooled-client=true").run(context -> {
            assertThat(context).hasNotFailed();
            Client client = context.getBean(Client.class);
            assertThat(client).isInstanceOf(FeignBlockingLoadBalancerClient.class);
            FeignBlockingLoadBalancerClient lbClient = (FeignBlockingLoadBalancerClient) client;
            assertThat(lbClient.getDelegate()).isInstanceOf(JavaHttpFeignClient.class);
            MeterRegistry meters = context.getBean(MeterRegistry.class);
            assertThat(meters.get("mall.internal.http.pooled_client.enabled").gauge().value()).isEqualTo(1.0);
        });
    }
}
