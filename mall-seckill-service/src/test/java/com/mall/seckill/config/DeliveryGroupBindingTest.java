package com.mall.seckill.config;

import com.mall.common.message.PurchaseGroups;
import com.mall.seckill.consumer.SeckillSoldConsumer;
import com.mall.seckill.job.SeckillActivityActivationJob;
import org.junit.jupiter.api.Test;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.service.AdmissionInventory;
import org.springframework.transaction.support.TransactionOperations;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;

class DeliveryGroupBindingTest {
    @Test
    void hotPeerMustNotRunTheActivityLifecycleEvenWhenItCanJoinKafka() {
        new ApplicationContextRunner()
                .withUserConfiguration(SeckillActivityActivationJob.class)
                .withPropertyValues("mall.kafka.hot-peer=true")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    assertEquals(0, context.getBeansOfType(SeckillActivityActivationJob.class).size());
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void bindsOneCompleteConsumerGroupPerRole(boolean peer) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class, SeckillSoldConsumer.class)
                .withBean(SeckillActivityMapper.class, () -> mock(SeckillActivityMapper.class))
                .withBean(AdmissionMapper.class, () -> mock(AdmissionMapper.class))
                .withBean(AdmissionInventory.class, () -> mock(AdmissionInventory.class))
                .withBean(TransactionOperations.class, () -> mock(TransactionOperations.class))
                .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false",
                        "mall.kafka.hot-peer=" + peer)
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var groups = context.getBean(PurchaseGroups.class);
                    var registry = context.getBean(KafkaListenerEndpointRegistry.class);
                    var listeners = registry.getListenerContainers().stream()
                            .filter(container -> Arrays.asList(Objects.requireNonNull(container.getContainerProperties().getTopics()))
                                    .contains("seckill-created-v2")).toList();
                    assertEquals(1, listeners.size());
                    var listener = listeners.get(0);
                    assertFalse(listener.isRunning());
                    var properties = listener.getContainerProperties();
                    String expected = "seckill-sold-counter-group" + (peer ? "-peer" : "");
                    assertEquals(expected, groups.sales());
                    assertEquals(expected, properties.getGroupId());
                    assertEquals(peer ? List.of("seckill-created-v2")
                            : List.of("seckill-order-created-topic", "seckill-created-v2"),
                            Arrays.asList(Objects.requireNonNull(properties.getTopics())));
                });
    }
}
