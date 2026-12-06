package com.mall.gateway.config;

import io.lettuce.core.ClientOptions;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class GatewayRedisConfig {

    @Bean
    LettuceClientConfigurationBuilderCustomizer publishRedisSignalsOnScheduler() {
        return builder -> builder.clientOptions(builder.build().getClientOptions().orElseGet(ClientOptions::create)
                .mutate().publishOnScheduler(true).build());
    }
}
