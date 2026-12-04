package com.mall.seckill.config;

import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.service.SeckillSoldOutGate;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class SeckillAdmissionPropertiesTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withInitializer(application -> application.getBeanFactory().setConversionService(
                    ApplicationConversionService.getSharedInstance()))
            .withUserConfiguration(Binding.class);

    @Test
    void defaultsToShardedModeAndAcceptsTheDefaultDuration() {
        context.run(application -> {
            assertEquals(Mode.REDIS_SHARDED, application.getBean(SeckillAdmissionProperties.class).mode());
            assertFalse(application.getBean(SeckillSoldOutGate.class).isSoldOut(10));
        });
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
