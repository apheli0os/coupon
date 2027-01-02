package com.mall.order.config;

import com.mall.common.constants.CommonConstant;
import com.mall.order.consumer.KafkaDurableOrderConsumer;
import com.mall.order.service.KafkaDurableOrderService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableOffsetTest {
    private static final String ENABLE = "mall.order.kafka-durable.group-offsets=";
    private static final String GAUGE = "mall.order.kafka_durable.group_offsets";
    private static final String TOPIC = CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER;
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(KafkaConfig.class, KafkaDurableOrderConsumer.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(KafkaDurableOrderService.class, () -> mock(KafkaDurableOrderService.class))
            .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false",
                    "mall.seckill.admission.mode=redis-kafka-durable");

    @Test
    void groupedCommitsRequireAnOrderedListener() {
        runner.withPropertyValues(ENABLE + "true").run(context -> assertThat(context.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalArgumentException.class).hasStackTraceContaining("group-offsets"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyDurableOrdersOptInAndEmptyPollFlushesTheRemainingSuccess(boolean grouped) {
        runner.withPropertyValues("mall.order.kafka-durable.batch-enabled=true", ENABLE + grouped)
                .run(context -> {
                    var endpoints = context.getBean(KafkaListenerEndpointRegistry.class);
                    var durable = durableListener(endpoints);
                    var settings = durable.getContainerProperties();
                    assertEquals(grouped ? ContainerProperties.AckMode.COUNT_TIME : ContainerProperties.AckMode.BATCH, settings.getAckMode());
                    assertTrue(settings.isSubBatchPerPartition());
                    assertTrue(settings.isSyncCommits());
                    assertEquals("false", settings.getKafkaConsumerProperties().getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
                    assertEquals(grouped ? 1.0 : 0.0, context.getBean(MeterRegistry.class).get(GAUGE).gauge().value());
                    var factory = context.getBean("kafkaDurableOrderListenerFactory", ConcurrentKafkaListenerContainerFactory.class);
                    assertEquals(ContainerProperties.AckMode.BATCH, factory.createContainer("unrelated").getContainerProperties().getAckMode());
                    endpoints.getListenerContainers().stream().filter(listener -> listener != durable)
                            .forEach(listener -> assertEquals(ContainerProperties.AckMode.RECORD, listener.getContainerProperties().getAckMode()));
                    if (grouped) {
                        assertEquals(2, settings.getAckCount());
                        assertEquals(100, settings.getAckTime());
                        assertTrue(settings.getPollTimeout() <= 100);
                        settings.setAckTime(60_000);
                    }
                    var commits = play(durable, Scenario.COUNT);
                    assertEquals(grouped ? List.of(4L, 6L) : List.of(2L, 4L, 6L), commits);
                });
    }

    private enum Scenario {
        COUNT, ELAPSED, STOP_AFTER_FAILURE, RETRY, INVALID_INDEX
    }

    @ParameterizedTest
    @EnumSource(value = Scenario.class, mode = EnumSource.Mode.EXCLUDE, names = "COUNT")
    void commitAndSeekFollowTheLastDurablePrefix(Scenario scenario) {
        runner.withPropertyValues("mall.order.kafka-durable.batch-enabled=true", ENABLE + "true")
                .run(context -> {
                    var durable = durableListener(context.getBean(KafkaListenerEndpointRegistry.class));
                    if (scenario != Scenario.ELAPSED) {
                        durable.getContainerProperties().setAckTime(60_000);
                    }
                    var commits = play(durable, scenario);
                    switch (scenario) {
                        case STOP_AFTER_FAILURE, INVALID_INDEX -> assertThat(commits).containsExactly(2L);
                        case ELAPSED -> assertThat(commits).isSorted().startsWith(2L).endsWith(6L);
                        case RETRY -> assertThat(commits).isSorted().allMatch(n -> n == 2 || n == 4).endsWith(4L);
                        default -> throw new AssertionError(scenario);
                    }
                });
    }

    private static AbstractMessageListenerContainer<?, ?> durableListener(KafkaListenerEndpointRegistry endpoints) {
        return (AbstractMessageListenerContainer<?, ?>) endpoints.getListenerContainers().stream()
                .filter(listener -> CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER.equals(listener.getGroupId()))
                .findFirst().orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static List<Long> play(AbstractMessageListenerContainer<?, ?> durable, Scenario scenario) throws InterruptedException {
        ConsumerFactory<String, String> factory = mock(ConsumerFactory.class);
        Consumer<String, String> broker = mock(Consumer.class);
        var commits = new CopyOnWriteArrayList<Long>();
        var finished = new CountDownLatch(1);
        var cursor = new AtomicInteger();
        boolean fail = scenario != Scenario.COUNT && scenario != Scenario.ELAPSED;
        long seekTo = scenario == Scenario.INVALID_INDEX ? 2L : 3L;
        var replayed = new CountDownLatch(1);
        when(factory.getConfigurationProperties()).thenReturn(Map.of(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false));
        when(factory.createConsumer(any(), any(), any(), any())).thenReturn(broker);
        when(broker.poll(any(Duration.class))).thenAnswer(call -> {
            int base = cursor.getAndAdd(2);
            if (scenario == Scenario.RETRY && base == 4 && replayed.getCount() == 0) {
                return new ConsumerRecords<>(Map.of(PARTITION, List.of(new ConsumerRecord<>(TOPIC, 0, 3, "42", "retry"))));
            }
            if (base >= (fail ? 4 : 6)) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
                return ConsumerRecords.empty();
            }
            return new ConsumerRecords<>(Map.of(PARTITION, List.of(
                    new ConsumerRecord<>(TOPIC, 0, base, "42", "a"), new ConsumerRecord<>(TOPIC, 0, base + 1, "42", "b"))));
        });
        doAnswer(call -> {
            Map<TopicPartition, OffsetAndMetadata> offsets = call.getArgument(0);
            long offset = offsets.get(PARTITION).offset();
            commits.add(offset);
            if ((!fail && offset == 6) || (scenario == Scenario.RETRY && offset == 4)) {
                finished.countDown();
            }
            return null;
        }).when(broker).commitSync(anyMap(), any(Duration.class));
        doAnswer(call -> {
            if (scenario == Scenario.RETRY) {
                replayed.countDown();
            } else {
                finished.countDown();
            }
            return null;
        }).when(broker).seek(PARTITION, seekTo);
        var container = new KafkaMessageListenerContainer<>(factory, durable.getContainerProperties());
        container.setCommonErrorHandler(durable.getCommonErrorHandler());
        container.setupMessageListener((BatchMessageListener<String, String>) batch -> {
            if (scenario == Scenario.ELAPSED && batch.get(0).offset() == 0) {
                try {
                    TimeUnit.MILLISECONDS.sleep(125);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
            if (fail && batch.get(0).offset() == 2) {
                throw new BatchListenerFailedException("unknown commit", scenario == Scenario.INVALID_INDEX ? 11 : 1);
            }
        });
        try {
            container.start();
            assertTrue(finished.await(6, TimeUnit.SECONDS), commits::toString);
        } finally {
            container.stop();
        }
        if (fail) {
            verify(broker).seek(PARTITION, seekTo);
        }
        verify(broker, never()).commitAsync(anyMap(), any());
        return commits;
    }

    @Test
    void dlqFactoryRespectsOptionalConcurrencyOverrideAndRejectsNegativeValues() {
        runner.withPropertyValues(
                        "spring.kafka.listener.concurrency=8",
                        "mall.order.kafka.dlq-concurrency=1",
                        "mall.order.kafka.idle-fetch-wait-ms=2000")
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    var factory = (ConcurrentKafkaListenerContainerFactory<?, ?>) context
                            .getBean("dlqKafkaListenerContainerFactory");
                    var container = (org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?>) factory
                            .createContainer("dlq-topic");
                    assertEquals(1, container.getConcurrency());
                    var props = container.getContainerProperties().getKafkaConsumerProperties();
                    assertEquals("1", props.getProperty(org.apache.kafka.clients.consumer.ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
                    assertEquals("2000", props.getProperty(org.apache.kafka.clients.consumer.ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
                });
        var config = new KafkaConfig();
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> config.dlqKafkaListenerContainerFactory(mock(), mock(), -1, 0));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> config.dlqKafkaListenerContainerFactory(mock(), mock(), 1, -1));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> config.dlqKafkaListenerContainerFactory(mock(), mock(), 1, 2501));
    }
}
