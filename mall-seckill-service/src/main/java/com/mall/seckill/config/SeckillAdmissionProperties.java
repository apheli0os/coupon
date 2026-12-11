package com.mall.seckill.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("mall.seckill.admission")
public record SeckillAdmissionProperties(@DefaultValue("redis-sharded") Mode mode,
        @DefaultValue("" + SeckillAdmissionProperties.DEFAULT_BATCH_SIZE) int batchSize,
        @DefaultValue(SeckillAdmissionProperties.DEFAULT_INITIAL_RETRY_DELAY_MILLIS + "ms") Duration initialRetryDelay) {
    private static final int DEFAULT_BATCH_SIZE = 64;
    private static final int DEFAULT_INITIAL_RETRY_DELAY_MILLIS = 500;
    private static final Duration DEFAULT_INITIAL_RETRY_DELAY = Duration.ofMillis(DEFAULT_INITIAL_RETRY_DELAY_MILLIS);

    @ConstructorBinding
    public SeckillAdmissionProperties {
        if (mode == null) {
            throw new IllegalArgumentException("Seckill admission mode must be configured");
        }
        if (batchSize < 1 || batchSize > 256) {
            throw new IllegalArgumentException("Admission batch size must be between 1 and 256");
        }
        if (initialRetryDelay == null || initialRetryDelay.isNegative() || initialRetryDelay.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException("Admission initial retry delay must be between 0 and 30 seconds");
        }
    }

    public SeckillAdmissionProperties(Mode mode) {
        this(mode, DEFAULT_BATCH_SIZE, DEFAULT_INITIAL_RETRY_DELAY);
    }

    public enum Mode { REDIS_SHARDED, SQL_DURABLE }

    public boolean redisSharded() {
        return mode == Mode.REDIS_SHARDED;
    }
}
