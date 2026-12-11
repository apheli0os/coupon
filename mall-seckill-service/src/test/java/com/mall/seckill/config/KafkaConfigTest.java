package com.mall.seckill.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class KafkaConfigTest {
    @Test
    void theDurableKafkaTemplateHasAnIndependentProducerWithOnlyItsOwnBlockLimit() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class, Clients.class)
                .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.producer.properties.max.block.ms=5000")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var templates = context.getBean(Templates.class);
                    assertSame(context.getBean("kafkaTemplate"), templates.sharded());
                    assertSame(context.getBean("durableOrderKafkaTemplate"), templates.durable());
                    var sharded = templates.sharded().getProducerFactory();
                    var durable = templates.durable().getProducerFactory();
                    assertNotSame(sharded, durable);
                    assertEquals("5000", sharded.getConfigurationProperties().get(ProducerConfig.MAX_BLOCK_MS_CONFIG).toString());
                    assertEquals(300, durable.getConfigurationProperties().get(ProducerConfig.MAX_BLOCK_MS_CONFIG));
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class Clients {
        @Bean
        Templates templates(KafkaTemplate<String, Object> sharded,
                @Qualifier("durableOrderKafkaTemplate") KafkaTemplate<String, Object> durable) {
            return new Templates(sharded, durable);
        }
    }

    record Templates(KafkaTemplate<String, Object> sharded, KafkaTemplate<String, Object> durable) { }
}
