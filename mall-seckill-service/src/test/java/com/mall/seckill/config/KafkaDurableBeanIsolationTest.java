package com.mall.seckill.config;

import com.mall.common.config.InternalServiceKey;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.seckill.consumer.KafkaDurableCancelConsumer;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.job.KafkaDurableRecoveryJob;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.KafkaDurableAdmissionService;
import com.mall.seckill.service.KafkaDurableFenceFollower;
import com.mall.seckill.service.KafkaDurableMetrics;
import com.mall.seckill.service.KafkaDurableProtectionGuard;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.mock.env.MockEnvironment;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class KafkaDurableBeanIsolationTest {

    @Configuration
    @EnableConfigurationProperties({SeckillAdmissionProperties.class, KafkaDurableProperties.class})
    static class StubInfraConfig {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        KafkaDurableReservationStore kafkaDurableReservationStore() {
            return mock(KafkaDurableReservationStore.class);
        }

        @Bean
        InternalServiceKey internalServiceKey() {
            return new InternalServiceKey("bean-test-secret", new MockEnvironment());
        }

        @Bean
        OrderFeignClient orderFeignClient() {
            return mock(OrderFeignClient.class);
        }

        @Bean
        SeckillSoldOutGate seckillSoldOutGate() {
            return mock(SeckillSoldOutGate.class);
        }

        @Bean
        SkuSales skuSales() {
            return mock(SkuSales.class);
        }

        @Bean
        AdmissionBacklog admissionBacklog() {
            return mock(AdmissionBacklog.class);
        }

        @Bean
        BusinessMetrics businessMetrics() {
            return mock(BusinessMetrics.class);
        }

        @Bean
        @SuppressWarnings("unchecked")
        ProducerFactory<String, Object> producerFactory() {
            return mock(ProducerFactory.class);
        }
    }

    @Configuration
    static class DurableTestOverrides {
        @Bean
        KafkaDurableFenceFollower kafkaDurableFenceFollower(KafkaDurableProperties props) {
            return new KafkaDurableFenceFollower(
                    props.topic(),
                    Duration.ofSeconds(1),
                    new MockConsumer<>(OffsetResetStrategy.EARLIEST),
                    false);
        }

        @Bean
        KafkaDurableProtectionGuard kafkaDurableProtectionGuard(
                SeckillAdmissionProperties mode,
                KafkaDurableProperties props,
                MeterRegistry registry) {
            return new KafkaDurableProtectionGuard(mode, props, "localhost:9092", registry);
        }

        @Bean("kafkaDurableKafkaTemplate")
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaDurableKafkaTemplate() {
            return mock(KafkaTemplate.class);
        }
    }

    @Test
    void defaultRedisShardedModeDoesNotRegisterKafkaDurableBeans() {
        new ApplicationContextRunner()
                .withPropertyValues("mall.seckill.admission.mode=redis-sharded")
                .withUserConfiguration(
                        StubInfraConfig.class,
                        KafkaDurableMetrics.class,
                        KafkaDurableProtectionGuard.class,
                        KafkaDurableFenceFollower.class,
                        KafkaDurableAdmissionService.class,
                        KafkaDurableRecoveryJob.class,
                        KafkaDurableCancelConsumer.class)
                .run(context -> {
                    assertTrue(context.getStartupFailure() == null);
                    assertFalse(context.containsBean("kafkaDurableProtectionGuard"));
                    assertFalse(context.containsBean("kafkaDurableMetrics"));
                    assertFalse(context.containsBean("kafkaDurableFenceFollower"));
                    assertFalse(context.containsBean("kafkaDurableAdmissionService"));
                    assertFalse(context.containsBean("kafkaDurableRecoveryJob"));
                    assertFalse(context.containsBean("kafkaDurableCancelConsumer"));
                });
    }

    @Test
    void redisKafkaDurableModeWiresAllBeansWithoutCircularDependencies() {
        new ApplicationContextRunner()
                .withPropertyValues(
                        "mall.seckill.admission.mode=redis-kafka-durable",
                        "spring.main.allow-bean-definition-overriding=true")
                .withUserConfiguration(
                        StubInfraConfig.class,
                        DurableTestOverrides.class,
                        KafkaDurableMetrics.class,
                        KafkaDurableAdmissionService.class,
                        KafkaDurableRecoveryJob.class,
                        KafkaDurableCancelConsumer.class)
                .run(context -> {
                    assertTrue(context.getStartupFailure() == null);
                    assertNotNull(context.getBean(KafkaDurableAdmissionService.class));
                    assertNotNull(context.getBean(KafkaDurableRecoveryJob.class));
                    assertNotNull(context.getBean(KafkaDurableCancelConsumer.class));
                    assertNotNull(context.getBean(KafkaDurableProtectionGuard.class));
                    assertNotNull(context.getBean(KafkaDurableFenceFollower.class));
                });
    }

    @Test
    void seckillAdmissionModeEnvAliasBindsAndRejectsUnsafeProtectionOrTopicMismatch() {
        ApplicationContextRunner base = new ApplicationContextRunner()
                .withInitializer(ctx -> {
                    try {
                        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                                .load("seckill-application", new ClassPathResource("application.yml"));
                        for (PropertySource<?> source : sources) {
                            ctx.getEnvironment().getPropertySources().addLast(source);
                        }
                    } catch (IOException e) {
                        throw new IllegalStateException(e);
                    }
                })
                .withUserConfiguration(StubInfraConfig.class);

        base.withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable")
                .run(context -> {
                    assertTrue(context.getStartupFailure() == null);
                    assertTrue(context.getBean(SeckillAdmissionProperties.class).redisKafkaDurable());
                });

        for (String badProp : List.of(
                "mall.seckill.kafka-durable.enforce-topic-protection=false",
                "mall.seckill.kafka-durable.min-replication-factor=2",
                "mall.seckill.kafka-durable.min-in-sync-replicas=1",
                "mall.seckill.kafka-durable.topic=wrong-topic",
                "mall.seckill.kafka-durable.cancel-topic=wrong-cancel")) {
            base.withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable", badProp)
                    .run(context -> assertNotNull(context.getStartupFailure(), "Expected failure for " + badProp));
        }
    }
}
