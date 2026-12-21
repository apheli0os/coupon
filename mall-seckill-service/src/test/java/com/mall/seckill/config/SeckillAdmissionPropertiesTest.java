package com.mall.seckill.config;

import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.service.SeckillSoldOutGate;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SeckillAdmissionPropertiesTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withInitializer(application -> application.getBeanFactory().setConversionService(
                    ApplicationConversionService.getSharedInstance()))
            .withUserConfiguration(Binding.class);

    @Test
    void defaultsToShardedModeAndAcceptsTheDefaultDuration() {
        context.run(application -> {
            var properties = application.getBean(SeckillAdmissionProperties.class);
            assertEquals(Mode.REDIS_SHARDED, properties.mode());
            assertEquals(64, properties.batchSize());
            assertEquals(192, properties.queueCapacity());
            assertEquals(Duration.ofSeconds(2), properties.queueTimeout());
            assertEquals(Duration.ofMillis(500), properties.initialRetryDelay());
            assertFalse(application.getBean(SeckillSoldOutGate.class).isSoldOut(10));
        });
    }

    @Test
    void bindsBatchSizeAndRetryDelayAndRejectsOutOfRangeValues() {
        context.withPropertyValues("mall.seckill.admission.batch-size=256", "mall.seckill.admission.initial-retry-delay=30s")
                .run(application -> {
                    var properties = application.getBean(SeckillAdmissionProperties.class);
                    assertEquals(256, properties.batchSize());
                    assertEquals(Duration.ofSeconds(30), properties.initialRetryDelay());
                });
        context.withPropertyValues("mall.seckill.admission.batch-size=0")
                .run(application -> assertNotNull(application.getStartupFailure()));
        context.withPropertyValues("mall.seckill.admission.initial-retry-delay=31s")
                .run(application -> assertNotNull(application.getStartupFailure()));
    }

    @Test
    void rejectsANullMode() {
        var invalid = assertThrows(IllegalArgumentException.class, () -> new SeckillAdmissionProperties(null));
        assertEquals("Seckill admission mode must be configured", invalid.getMessage());
    }

    @Test
    void bindsDurableModeAndAllowsDisablingTheSoldOutCache() {
        context.withPropertyValues("mall.seckill.admission.mode=sql-durable", "mall.seckill.sold-out-cache-ttl=0s")
                .run(application -> {
                    assertEquals(Mode.SQL_DURABLE, application.getBean(SeckillAdmissionProperties.class).mode());
                    var gate = application.getBean(SeckillSoldOutGate.class);
                    gate.markSoldOut(10);
                    assertFalse(gate.isSoldOut(10));
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(SeckillAdmissionProperties.class)
    @Import(SeckillSoldOutGate.class)
    static class Binding { }
}
