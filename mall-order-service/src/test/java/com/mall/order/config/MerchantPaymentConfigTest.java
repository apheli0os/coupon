package com.mall.order.config;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.PaymentCapturePublisher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class MerchantPaymentConfigTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(MerchantPaymentConfig.class, PaymentCapturedConsumer.class, PaymentCapturePublisher.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(LocalPaymentTransactions.class, () -> mock(LocalPaymentTransactions.class))
            .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false");

    @Test
    void synchronousByDefault() {
        runner.run(ctx -> assertThat(ctx).hasNotFailed()
                .doesNotHaveBean(PaymentCapturedConsumer.class).doesNotHaveBean(PaymentCapturePublisher.class)
                .doesNotHaveBean("merchantPaymentListenerFactory").doesNotHaveBean("paymentCapturedTopic"));
    }

    @Test
    void dedicatedPaymentProducerDoesNotChangeTheSharedFactory() {
        runner.withPropertyValues("mall.order.payment.async-posting=true",
                "mall.order.payment.capture-linger-ms=0", "spring.kafka.producer.properties.linger.ms=1")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed().hasSingleBean(PaymentCapturePublisher.class);
                    assertEquals(0.0, ctx.getBean(MeterRegistry.class)
                            .get("mall.order.payment.dispatch.linger.ms").gauge().value());
                    var shared = ctx.getBean(org.springframework.kafka.core.KafkaTemplate.class);
                    assertEquals("1", String.valueOf(shared.getProducerFactory().getConfigurationProperties().get("linger.ms")));
                });
    }

    @Test
    void combiningPartitionsStillCommitsOffsetsSynchronouslyOnlyAfterThePollCompletes() {
        runner.withPropertyValues("mall.order.payment.async-posting=true",
                "mall.order.payment.merchant-merge-poll=true", "mall.order.payment.merchant-batch-size=8").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            var listener = ctx.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().iterator().next();
            var props = ((AbstractMessageListenerContainer<?, ?>) listener).getContainerProperties();
            assertThat(props.isSubBatchPerPartition()).isFalse();
            assertTrue(props.isSyncCommits());
            assertEquals(ContainerProperties.AckMode.BATCH, props.getAckMode());
            assertEquals("false", props.getKafkaConsumerProperties().getProperty("enable.auto.commit"));
            assertEquals("64", props.getKafkaConsumerProperties().getProperty("max.poll.records"));
        });
    }

    @Test
    void merchantListenerIsIndependentAndUsesExplicitSynchronousOffsets() {
        runner.withPropertyValues("mall.order.payment.async-posting=true", "mall.kafka.topic.replicas=3").run(ctx -> {
            assertThat(ctx).hasNotFailed().hasSingleBean(PaymentCapturedConsumer.class).hasSingleBean(PaymentCapturePublisher.class);
            var topic = ctx.getBean("paymentCapturedTopic", NewTopic.class);
            assertEquals(PaymentCapturedMessage.TOPIC, topic.name());
            var quarantine = ctx.getBean("paymentQuarantineTopic", NewTopic.class);
            assertEquals(PaymentCapturedMessage.QUARANTINE, quarantine.name());
            assertEquals("compact", quarantine.configs().get("cleanup.policy"));
            assertEquals("2", quarantine.configs().get("min.insync.replicas"));
            assertEquals("2", topic.configs().get("min.insync.replicas"));
            var listener = ctx.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().iterator().next();
            assertEquals(PaymentCapturedMessage.GROUP, listener.getGroupId());
            assertTrue(((AbstractMessageListenerContainer<?, ?>) listener).getContainerProperties().isSubBatchPerPartition());
            var props = ((AbstractMessageListenerContainer<?, ?>) listener).getContainerProperties();
            assertEquals(ContainerProperties.AckMode.BATCH, props.getAckMode());
            assertTrue(props.isSyncCommits());
            assertEquals("false", props.getKafkaConsumerProperties().getProperty("enable.auto.commit"));
            assertEquals(1.0, ctx.getBean(MeterRegistry.class)
                    .get("mall.order.payment.merchant.batch.limit").gauge().value());
        });
    }

    @Test
    void merchantBatchLimitGaugeReflectsConfiguredConsumerBatchSize() {
        runner.withPropertyValues("mall.order.payment.async-posting=true",
                "mall.order.payment.merchant-batch-size=6")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed().hasSingleBean(PaymentCapturedConsumer.class);
                    assertEquals(6.0, ctx.getBean(MeterRegistry.class)
                            .get("mall.order.payment.merchant.batch.limit").gauge().value());
                });
    }
}
