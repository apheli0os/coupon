package com.mall.order.config;

import com.mall.common.trace.JavaHttpFeignClient;
import feign.Client;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.loadbalancer.config.BlockingLoadBalancerClientAutoConfiguration;
import org.springframework.cloud.loadbalancer.config.LoadBalancerAutoConfiguration;
import org.springframework.cloud.openfeign.FeignAutoConfiguration;
import org.springframework.cloud.openfeign.loadbalancer.FeignBlockingLoadBalancerClient;
import org.springframework.cloud.openfeign.loadbalancer.FeignLoadBalancerAutoConfiguration;

import static org.assertj.core.api.Assertions.assertThat;

class PooledFeignClientConfigTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    LoadBalancerAutoConfiguration.class,
                    BlockingLoadBalancerClientAutoConfiguration.class,
                    FeignLoadBalancerAutoConfiguration.class,
                    FeignAutoConfiguration.class))
            .withUserConfiguration(PooledFeignClientConfig.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new);

    @Test
    void usesDefaultFeignClientByDefault() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            Client client = context.getBean(Client.class);
            assertThat(client).isInstanceOf(FeignBlockingLoadBalancerClient.class);
            FeignBlockingLoadBalancerClient lbClient = (FeignBlockingLoadBalancerClient) client;
            assertThat(lbClient.getDelegate()).isNotInstanceOf(JavaHttpFeignClient.class);
            MeterRegistry meters = context.getBean(MeterRegistry.class);
            assertThat(meters.find("mall.internal.http.pooled_client.enabled").gauge()).isNull();
        });
    }

    @Test
    void wrapsJavaHttpFeignClientInsideLoadBalancerClientWhenEnabledWithRealAutoConfiguration() {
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

    @Test
    void fallsBackToDirectJavaHttpClientWithoutLoadBalancer() {
        new ApplicationContextRunner()
                .withUserConfiguration(PooledFeignClientConfig.class)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues("mall.internal.http.pooled-client=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(Client.class)).isInstanceOf(JavaHttpFeignClient.class);
                });
    }
}
