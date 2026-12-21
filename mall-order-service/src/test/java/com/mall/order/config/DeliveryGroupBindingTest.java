package com.mall.order.config;

import com.mall.common.message.PurchaseGroups;
import com.mall.order.consumer.SeckillOrderConsumer;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.service.OrderService;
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
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void bindsOneCompleteConsumerGroupPerRole(boolean peer) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class, SeckillOrderConsumer.class)
                .withBean(OrderService.class, () -> mock(OrderService.class))
                .withBean(AdmissionFeignClient.class, () -> mock(AdmissionFeignClient.class))
                .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false",
                        "mall.kafka.hot-peer=" + peer)
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var groups = context.getBean(PurchaseGroups.class);
                    var registry = context.getBean(KafkaListenerEndpointRegistry.class);
                    var listeners = registry.getListenerContainers().stream()
                            .filter(container -> Arrays.asList(Objects.requireNonNull(container.getContainerProperties().getTopics()))
                                    .contains("seckill-admission-v2")).toList();
                    assertEquals(1, listeners.size());
                    var listener = listeners.get(0);
                    assertFalse(listener.isRunning());
                    var properties = listener.getContainerProperties();
                    String expected = "order-admission-v2-group" + (peer ? "-peer" : "");
                    assertEquals(expected, groups.orders());
                    assertEquals(expected, properties.getGroupId());
                    assertEquals(List.of("seckill-admission-v2"),
                            Arrays.asList(Objects.requireNonNull(properties.getTopics())));
                });
    }
}
