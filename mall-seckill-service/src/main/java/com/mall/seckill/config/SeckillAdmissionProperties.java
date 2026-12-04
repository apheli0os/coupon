package com.mall.seckill.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("mall.seckill.admission")
public record SeckillAdmissionProperties(@DefaultValue("redis-sharded") Mode mode) {

    public enum Mode { REDIS_SHARDED, SQL_DURABLE }

    public boolean redisSharded() {
        return mode == Mode.REDIS_SHARDED;
    }
}
