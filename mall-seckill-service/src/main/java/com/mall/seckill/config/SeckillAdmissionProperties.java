package com.mall.seckill.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("mall.seckill.admission")
public record SeckillAdmissionProperties(@DefaultValue("redis-sharded") Mode mode,
        @DefaultValue("32") int batchSize, @DefaultValue("500ms") Duration initialRetryDelay) {

    @ConstructorBinding
    public SeckillAdmissionProperties {
        if (batchSize < 1 || batchSize > 256) {
            throw new IllegalArgumentException("Admission batch size must be between 1 and 256");
        }
        if (initialRetryDelay == null || initialRetryDelay.isNegative() || initialRetryDelay.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException("Admission initial retry delay must be between 0 and 30 seconds");
        }
    }

    public SeckillAdmissionProperties(Mode mode) {
        this(mode, 32, Duration.ofMillis(500));
    }

    public enum Mode { REDIS_SHARDED, SQL_DURABLE }

    public boolean redisSharded() {
        return mode == Mode.REDIS_SHARDED;
    }
}
