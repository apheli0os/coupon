package com.mall.common.config;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;

@Configuration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(name = "spring.cloud.loadbalancer.configurations", havingValue = "health-check")
public class LoadBalancerHealthCheckConfig {

    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(1);

    @Bean
    @ConditionalOnMissingBean(RestTemplate.class)
    public RestTemplate loadBalancerHealthCheckRestTemplate(ObjectProvider<RestTemplateBuilder> builders) {
        return builders.getIfAvailable(RestTemplateBuilder::new)
                .setConnectTimeout(PROBE_TIMEOUT)
                .setReadTimeout(PROBE_TIMEOUT)
                .build();
    }
}
