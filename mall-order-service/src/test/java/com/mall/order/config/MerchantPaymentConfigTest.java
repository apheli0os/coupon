package com.mall.order.config;

import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.PaymentCapturePublisher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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

    @ParameterizedTest
    @CsvSource({"false,1,", "true,8,0"})
    void merchantFetchWaitDefaultOrZeroPreservesInheritedConsumerSettings(boolean mergePoll, int batchSize, String explicitWait) {
        var context = runner.withUserConfiguration(OtherListener.class).withPropertyValues(
                "mall.order.payment.async-posting=true",
                "mall.order.payment.merchant-merge-poll=" + mergePoll,
                "mall.order.payment.merchant-batch-size=" + batchSize,
                "spring.kafka.consumer.properties[fetch.min.bytes]=16384",
                "spring.kafka.consumer.properties[fetch.max.wait.ms]=20");
        if (explicitWait != null) {
            context = context.withPropertyValues("mall.order.payment.merchant-fetch-wait-ms=" + explicitWait);
        }
        context.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            var merchant = containerByGroup(ctx, PaymentCapturedMessage.GROUP);
            var props = merchant.getContainerProperties();
            assertFalse(merchant.isRunning());
            assertNull(props.getKafkaConsumerProperties().getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            assertNull(props.getKafkaConsumerProperties().getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            assertEquals("64", props.getKafkaConsumerProperties().getProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
            assertTrue(props.isSyncCommits());
            assertEquals(ContainerProperties.AckMode.BATCH, props.getAckMode());
            var sharedConsumer = ctx.getBean(ConsumerFactory.class).getConfigurationProperties();
            assertEquals("16384", String.valueOf(sharedConsumer.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG)));
            assertEquals("20", String.valueOf(sharedConsumer.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG)));
            var registry = ctx.getBean(MeterRegistry.class);
            assertEquals(0.0, registry.get("mall.order.payment.merchant.fetch.wait.ms").gauge().value());
            assertEquals(0.0, registry.get("mall.order.payment.merchant.fetch.min.bytes").gauge().value());
        });
    }

    @ParameterizedTest
    @CsvSource({"2,1", "8,25", "8,100"})
    void merchantFetchWaitOverridesOnlyMerchantListenerAndKeepsDeliveryGuarantees(int batchSize, int fetchWaitMs) {
        runner.withUserConfiguration(OtherListener.class).withPropertyValues(
                "mall.order.payment.async-posting=true",
                "mall.order.payment.merchant-merge-poll=true",
                "mall.order.payment.merchant-batch-size=" + batchSize,
                "mall.order.payment.merchant-fetch-wait-ms=" + fetchWaitMs,
                "spring.kafka.consumer.properties[fetch.min.bytes]=16384",
                "spring.kafka.consumer.properties[fetch.max.wait.ms]=20",
                "spring.kafka.producer.properties[linger.ms]=1").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            var merchant = containerByGroup(ctx, PaymentCapturedMessage.GROUP);
            var other = containerByGroup(ctx, OtherListener.GROUP);
            assertFalse(merchant.isRunning());
            assertFalse(other.isRunning());
            var props = merchant.getContainerProperties();
            assertFalse(props.isSubBatchPerPartition());
            assertTrue(props.isSyncCommits());
            assertEquals(ContainerProperties.AckMode.BATCH, props.getAckMode());
            assertEquals("false", props.getKafkaConsumerProperties().getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
            assertEquals("64", props.getKafkaConsumerProperties().getProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
            assertEquals("4096", props.getKafkaConsumerProperties().getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            assertEquals(Integer.toString(fetchWaitMs),
                    props.getKafkaConsumerProperties().getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            var otherProps = other.getContainerProperties().getKafkaConsumerProperties();
            assertNull(otherProps.getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            assertNull(otherProps.getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            var sharedConsumer = ctx.getBean(ConsumerFactory.class).getConfigurationProperties();
            assertEquals("16384", String.valueOf(sharedConsumer.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG)));
            assertEquals("20", String.valueOf(sharedConsumer.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG)));
            var sharedProducer = ctx.getBean(KafkaTemplate.class).getProducerFactory().getConfigurationProperties();
            assertEquals("1", String.valueOf(sharedProducer.get("linger.ms")));
            assertNull(sharedProducer.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
            assertNull(sharedProducer.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
            var registry = ctx.getBean(MeterRegistry.class);
            assertEquals((double) fetchWaitMs,
                    registry.get("mall.order.payment.merchant.fetch.wait.ms").gauge().value());
            assertEquals(4096.0, registry.get("mall.order.payment.merchant.fetch.min.bytes").gauge().value());
        });
    }

    @ParameterizedTest
    @CsvSource({"true,8,-1", "true,8,101", "false,8,1", "true,1,1", "false,1,10"})
    void rejectsInvalidOrUnmergedMerchantFetchWaitConfiguration(boolean mergePoll, int batchSize, int fetchWaitMs) {
        runner.withPropertyValues(
                "mall.order.payment.async-posting=true",
                "mall.order.payment.merchant-merge-poll=" + mergePoll,
                "mall.order.payment.merchant-batch-size=" + batchSize,
                "mall.order.payment.merchant-fetch-wait-ms=" + fetchWaitMs)
                .run(ctx -> assertThat(ctx).hasFailed().getFailure()
                        .hasRootCauseInstanceOf(IllegalArgumentException.class));
    }

    private static AbstractMessageListenerContainer<?, ?> containerByGroup(
            AssertableApplicationContext ctx, String groupId) {
        return ctx.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers().stream()
                .filter(container -> groupId.equals(container.getGroupId()))
                .map(container -> (AbstractMessageListenerContainer<?, ?>) container)
                .findFirst()
                .orElseThrow();
    }

    static class OtherListener {
        static final String GROUP = "other-consumer-group";

        @KafkaListener(topics = "other-topic", groupId = GROUP)
        void onMessage(String payload) {
        }
    }
}
