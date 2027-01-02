package com.mall.seckill.config;

import com.mall.common.constants.CommonConstant;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class KafkaConfigTest {
    @Test
    void readinessWaitsForTheSalesConfirmationGroupEvenIfTheCancellationGroupIsReady() {
        var health = new SoldConsumerHealthIndicator(CommonConstant.MQ_GROUP_SECKILL_SOLD);
        var registry = new SimpleMeterRegistry();
        health.bindTo(registry);
        Consumer<?, ?> consumer = mock();
        when(consumer.groupMetadata()).thenReturn(new ConsumerGroupMetadata("seckill-cancel-counter-group"),
                new ConsumerGroupMetadata(CommonConstant.MQ_GROUP_SECKILL_SOLD));
        assertEquals(Status.OUT_OF_SERVICE, health.health().getStatus());
        health.onPartitionsAssigned(consumer, List.of());
        assertEquals(0, registry.get("mall.seckill.sold.group.joined").gauge().value());
        health.onPartitionsAssigned(consumer, List.of());
        assertEquals(Status.UP, health.health().getStatus());
        assertEquals(1, registry.get("mall.seckill.sold.group.joined").gauge().value());
        registry.close();
    }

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

    @Test
    void durableCancelFactoryRespectsOptionalConcurrencyOverrideAndRejectsNegativeValues() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class)
                .withBean(KafkaDurableProperties.class, () -> new KafkaDurableProperties(
                        CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER,
                        CommonConstant.MQ_TOPIC_KAFKA_DURABLE_CANCEL,
                        3, 2, java.time.Duration.ofSeconds(3),
                        java.time.Duration.ofSeconds(2), java.time.Duration.ofSeconds(10), true))
                .withPropertyValues(
                        "spring.kafka.admin.auto-create=false",
                        "spring.kafka.listener.concurrency=4",
                        "mall.seckill.admission.mode=redis-kafka-durable",
                        "mall.seckill.kafka.cancel-concurrency=1")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var factory = (org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory<?, ?>) context
                            .getBean("kafkaDurableCancelListenerFactory");
                    var container = (org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?>) factory
                            .createContainer("cancel-topic");
                    assertEquals(1, container.getConcurrency());
                });
        var config = new KafkaConfig();
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> config.kafkaDurableCancelListenerFactory(mock(), mock(), mock(), -1));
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
