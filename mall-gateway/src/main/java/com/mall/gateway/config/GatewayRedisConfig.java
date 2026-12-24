package com.mall.gateway.config;

import io.lettuce.core.ClientOptions;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class GatewayRedisConfig {

    @Bean
    LettuceClientConfigurationBuilderCustomizer publishRedisSignalsOnScheduler() {
        return builder -> {
            var options = builder.build().getClientOptions().orElseGet(ClientOptions::create);
            builder.clientOptions(options.mutate().publishOnScheduler(true)
                    .requestQueueSize(Math.min(4096, options.getRequestQueueSize()))
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS).build());
        };
    }
}
