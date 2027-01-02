package com.mall.order.config;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.consumer.KafkaDurableOrderConsumer;
import com.mall.order.service.KafkaDurableOrderService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableOrderBeanIsolationTest {

    private static final String FETCH_WAIT_PROPERTY = "mall.order.kafka-durable.fetch-wait-ms";
    private static final String FETCH_WAIT_METRIC = "mall.order.kafka_durable.listener_fetch_wait_ms";
    private static final String LISTENER_BATCHES = "mall.order.kafka_durable.listener_batches";
    private static final String SEGMENT_FALLBACKS = "mall.order.kafka_durable.segment_fallbacks";
    private static final String LIMIT = "mall.order.kafka-durable.segment-limit=";
    private static final String LIMIT_METRIC = "mall.order.kafka_durable.segment_limit";

    @Configuration
    static class StubOrderInfra {
        @Bean
        KafkaDurableOrderService kafkaDurableOrderService() {
            return mock(KafkaDurableOrderService.class);
        }

        @Bean
        @SuppressWarnings("unchecked")
        ConsumerFactory<Object, Object> consumerFactory() {
            return mock(ConsumerFactory.class);
        }

        @Bean
        ConcurrentKafkaListenerContainerFactoryConfigurer listenerConfigurer() {
            return mock(ConcurrentKafkaListenerContainerFactoryConfigurer.class);
        }

        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    private static ApplicationContextRunner runnerWithOrderYaml() {
        return new ApplicationContextRunner()
                .withInitializer(ctx -> {
                    try {
                        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                                .load("order-application", new ClassPathResource("application.yml"));
                        for (PropertySource<?> source : sources) {
                            ctx.getEnvironment().getPropertySources().addLast(source);
                        }
                    } catch (IOException e) {
                        throw new IllegalStateException(e);
                    }
                })
                .withUserConfiguration(StubOrderInfra.class, KafkaConfig.class, KafkaDurableOrderConsumer.class);
    }

    @Test
    void defaultModeDoesNotRegisterKafkaDurableOrderConsumerOrTopics() {
        runnerWithOrderYaml().run(context -> {
            assertNull(context.getStartupFailure());
            assertFalse(context.containsBean("kafkaDurableOrderConsumer"));
            assertFalse(context.containsBean("kafkaDurableTopics"));
            assertFalse(context.containsBean("kafkaDurableOrderListenerFactory"));
        });
    }

    @Test
    void seckillAdmissionModeEnvAliasActivatesOrderConsumerAndTopics() {
        runnerWithOrderYaml()
                .withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    assertNotNull(context.getBean(KafkaDurableOrderConsumer.class));
                    assertTrue(context.getBean(KafkaDurableOrderConsumer.Dispatcher.class) instanceof KafkaDurableOrderConsumer.Single);
                    assertTrue(context.containsBean("kafkaDurableTopics"));
                });
    }

    @Test
    void explicitOrderedBatchesHaveExactlyOneDispatcherAndPartitionBoundaries() {
        runnerWithOrderYaml()
                .withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable", "mall.order.kafka-durable.batch-enabled=true")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    assertTrue(context.getBean(KafkaDurableOrderConsumer.Dispatcher.class)
                            instanceof KafkaDurableOrderConsumer.OrderedBatch);
                    var factory = context.getBean("kafkaDurableOrderListenerFactory", ConcurrentKafkaListenerContainerFactory.class);
                    var properties = factory.getContainerProperties();
                    assertEquals(ContainerProperties.AckMode.BATCH, properties.getAckMode());
                    assertTrue(properties.isSubBatchPerPartition());
                    assertEquals(16, context.getBean(MeterRegistry.class).get(LIMIT_METRIC).gauge().value());
                });
    }

    @Test
    void largerSegmentsRequireExplicitOrderedDispatchAndExportAppliedLimit() {
        var durable = runnerWithOrderYaml().withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable");
        durable.withPropertyValues(LIMIT + 32).run(context -> assertThat(context).hasFailed());
        var ordered = durable.withPropertyValues("mall.order.kafka-durable.batch-enabled=true");
        for (int bad : List.of(-1, 0, 15, 17, 31, 33, 96, 257, 512)) {
            ordered.withPropertyValues(LIMIT + bad).run(context -> assertThat(context).hasFailed());
        }
        for (int limit : List.of(32, 64, 128, 256)) {
            ordered.withPropertyValues(LIMIT + limit, "mall.order.kafka-durable.batch-redis=true").run(context -> {
                assertNull(context.getStartupFailure());
                assertEquals(limit, context.getBean(MeterRegistry.class).get(LIMIT_METRIC).gauge().value());
                var batch = records(limit);
                var service = context.getBean(KafkaDurableOrderService.class);
                when(service.tryCreateBatch(eq(batch), any())).thenReturn(true);
                context.getBean(KafkaDurableOrderConsumer.OrderedBatch.class).accept(batch);
                verify(service).tryCreateBatch(eq(batch), any());
            });
        }
    }

    @Test
    void extendedAttemptCanFallBackToTwoOriginalSegmentsWithoutMixingInTheNextSegment() {
        var service = mock(KafkaDurableOrderService.class);
        var rows = records(65);
        when(service.tryCreateBatch(any(), any())).thenReturn(false, true, true, true);
        var metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), metrics, 32);
            listener.accept(rows);
            var calls = org.mockito.Mockito.inOrder(service);
            calls.verify(service).tryCreateBatch(eq(rows.subList(0, 32)), any());
            calls.verify(service).tryCreateBatch(eq(rows.subList(0, 16)), any());
            calls.verify(service).tryCreateBatch(eq(rows.subList(16, 32)), any());
            calls.verify(service).tryCreateBatch(eq(rows.subList(32, 64)), any());
            calls.verify(service).consume(same(rows.get(64).value()), eq(2), eq(74L), any());
            calls.verifyNoMoreInteractions();
            assertEquals(0, metrics.get(SEGMENT_FALLBACKS).counter().count());
            assertThat(metrics.scrape()).contains("mall_order_kafka_durable_extended_splits_total 1.0",
                    "mall_order_kafka_durable_extended_batches_total 1.0", "mall_order_kafka_durable_extended_orders_total 32.0",
                    "mall_order_kafka_durable_segment_limit 32.0");
        } finally {
            metrics.close();
        }
    }

    @Test
    void splitRecoverySeeksTheExactUnconfirmedRowAndNeverRetriesAnUnknownCommitInline() {
        var service = mock(KafkaDurableOrderService.class);
        var rows = records(63);
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), null, 32);
        var ambiguous = new DataAccessResourceFailureException("commit result unknown");
        when(service.tryCreateBatch(any(), any())).thenReturn(true).thenThrow(ambiguous);
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(32, failure.getIndex());
        assertSame(ambiguous, failure.getCause());
        verify(service, times(2)).tryCreateBatch(any(), any());
        verify(service, never()).consume(any(), any(), any(), any());

        var replay = mock(KafkaDurableOrderService.class);
        var retry = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(replay), null, 32);
        when(replay.tryCreateBatch(any(), any())).thenReturn(true, false, true, false);
        when(replay.consume(same(rows.get(50).value()), eq(2), eq(60L), any())).thenThrow(ambiguous);
        assertEquals(50, assertThrows(BatchListenerFailedException.class, () -> retry.accept(rows)).getIndex());
        verify(replay).tryCreateBatch(eq(rows.subList(48, 63)), any());
        verify(replay, times(3)).consume(any(), eq(2), any(), any());
        verify(replay, never()).consume(same(rows.get(51).value()), any(), any(), any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void springRegistersOnlyOneOrderListenerWithoutStartingIt(boolean batch) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class, KafkaDurableOrderConsumer.class)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(KafkaDurableOrderService.class, () -> mock(KafkaDurableOrderService.class))
                .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false",
                        "mall.seckill.admission.mode=redis-kafka-durable",
                        "mall.order.kafka-durable.batch-enabled=" + batch)
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var registry = context.getBean(KafkaListenerEndpointRegistry.class);
                    var listeners = registry.getListenerContainers().stream()
                            .filter(c -> "order-kafka-durable-v1-group".equals(c.getContainerProperties().getGroupId()))
                            .toList();
                    assertEquals(1, listeners.size());
                    var listener = listeners.get(0);
                    assertFalse(listener.isRunning());
                    assertEquals(batch ? ContainerProperties.AckMode.BATCH : ContainerProperties.AckMode.RECORD,
                            listener.getContainerProperties().getAckMode());
                    assertNull(listener.getContainerProperties().getKafkaConsumerProperties()
                            .getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
                    assertNull(listener.getContainerProperties().getKafkaConsumerProperties()
                            .getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
                    var meters = context.getBean(MeterRegistry.class);
                    if (batch) {
                        assertEquals(0.0, meters.get(FETCH_WAIT_METRIC).gauge().value());
                    } else {
                        assertNull(meters.find(FETCH_WAIT_METRIC).gauge());
                        assertNull(meters.find(LISTENER_BATCHES).counter());
                        assertNull(meters.find(SEGMENT_FALLBACKS).counter());
                    }
                });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100})
    void springAppliesFetchOnlyToTheOrderedDurableOrderContainer(int waitMillis) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaConfig.class, KafkaDurableOrderConsumer.class)
                .withBean(MeterRegistry.class, () -> new PrometheusMeterRegistry(PrometheusConfig.DEFAULT))
                .withBean(KafkaDurableOrderService.class, () -> mock(KafkaDurableOrderService.class))
                .withPropertyValues("spring.kafka.admin.auto-create=false", "spring.kafka.listener.auto-startup=false",
                        "mall.seckill.admission.mode=redis-kafka-durable", "mall.order.kafka-durable.batch-enabled=true",
                        FETCH_WAIT_PROPERTY + "=" + waitMillis,
                        "spring.kafka.consumer.properties[fetch.min.bytes]=8192",
                        "spring.kafka.consumer.properties[fetch.max.wait.ms]=37")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var containers = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers();
                    var ordered = containers.stream()
                            .filter(container -> CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER
                                    .equals(container.getContainerProperties().getGroupId()))
                            .findFirst().orElseThrow().getContainerProperties();
                    var dlq = containers.stream()
                            .filter(container -> (CommonConstant.MQ_GROUP_KAFKA_DURABLE_ORDER + "-dlq")
                                    .equals(container.getContainerProperties().getGroupId()))
                            .findFirst().orElseThrow().getContainerProperties();
                    var factory = context.getBean("kafkaDurableOrderListenerFactory", ConcurrentKafkaListenerContainerFactory.class);
                    var other = factory.createContainer("other-orders").getContainerProperties();
                    var overrides = ordered.getKafkaConsumerProperties();
                    assertEquals(ContainerProperties.AckMode.BATCH, ordered.getAckMode());
                    assertTrue(ordered.isSubBatchPerPartition());
                    assertEquals(ContainerProperties.AckMode.RECORD, dlq.getAckMode());
                    assertEquals(waitMillis == 0 ? null : Integer.toString(waitMillis),
                            overrides.getProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
                    assertEquals(waitMillis == 0 ? null : "4096", overrides.getProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
                    for (var properties : List.of(dlq, other, factory.getContainerProperties())) {
                        assertFalse(properties.getKafkaConsumerProperties().containsKey(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG));
                        assertFalse(properties.getKafkaConsumerProperties().containsKey(ConsumerConfig.FETCH_MIN_BYTES_CONFIG));
                    }
                    var shared = context.getBean(ConsumerFactory.class).getConfigurationProperties();
                    assertEquals("37", String.valueOf(shared.get(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG)));
                    assertEquals("8192", String.valueOf(shared.get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG)));
                    var registry = (PrometheusMeterRegistry) context.getBean(MeterRegistry.class);
                    assertEquals(1, registry.find(FETCH_WAIT_METRIC).meters().size());
                    assertEquals((double) waitMillis, registry.get(FETCH_WAIT_METRIC).gauge().value());
                    String exported = "mall_order_kafka_durable_listener_fetch_wait_ms";
                    assertTrue(registry.scrape(TextFormat.CONTENT_TYPE_004, Set.of(exported))
                            .contains(exported + " " + (double) waitMillis));
                });
    }

    @Test
    void rejectsFetchOutsideTheRangeOrWithoutOrderedDurableConsumption() {
        var durable = runnerWithOrderYaml().withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable");
        for (int waitMillis : List.of(-1, 101)) {
            durable.withPropertyValues("mall.order.kafka-durable.batch-enabled=true", FETCH_WAIT_PROPERTY + "=" + waitMillis)
                    .run(context -> assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalArgumentException.class).hasStackTraceContaining("fetch-wait-ms"));
        }
        durable.withPropertyValues(FETCH_WAIT_PROPERTY + "=25").run(context -> assertThat(context.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalArgumentException.class).hasStackTraceContaining("requires ordered batches"));
        runnerWithOrderYaml().withPropertyValues("SECKILL_ADMISSION_MODE=sql-durable", FETCH_WAIT_PROPERTY + "=25")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    assertFalse(context.containsBean("kafkaDurableOrderListenerFactory"));
                    assertNull(context.getBean(MeterRegistry.class).find(FETCH_WAIT_METRIC).gauge());
                });
    }

    @Test
    void orderedCallbacksExportFixedSizeBucketsAndOnlyCountDeclinedMultiRecordSegments() {
        var service = mock(KafkaDurableOrderService.class);
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry);
            for (String size : List.of("one", "small", "medium", "full", "large")) {
                assertEquals(0.0, registry.get(LISTENER_BATCHES).tag("size", size).counter().count());
            }
            assertEquals(0.0, registry.get(SEGMENT_FALLBACKS).counter().count());
            for (int size : List.of(0, 1, 2, 4, 5, 15, 16, 17, 18)) {
                listener.accept(records(size));
            }
            var successful = records(2);
            when(service.tryCreateBatch(eq(successful), any())).thenReturn(true);
            listener.accept(successful);
            var unconfirmed = records(5);
            var failure = new DataAccessResourceFailureException("offline");
            when(service.tryCreateBatch(eq(unconfirmed), any())).thenThrow(failure);
            var thrown = assertThrows(BatchListenerFailedException.class, () -> listener.accept(unconfirmed));
            assertEquals(0, thrown.getIndex());
            assertSame(failure, thrown.getCause());
            verify(service, never()).consume(same(unconfirmed.get(0).value()), eq(2), eq(10L), any());
            assertEquals(8.0, registry.get(SEGMENT_FALLBACKS).counter().count());
            var scraped = registry.scrape(TextFormat.CONTENT_TYPE_004, Set.of(
                    "mall_order_kafka_durable_listener_batches_total", "mall_order_kafka_durable_segment_fallbacks_total"));
            assertThat(scraped).contains(
                    "mall_order_kafka_durable_listener_batches_total{size=\"one\",} 1.0",
                    "mall_order_kafka_durable_listener_batches_total{size=\"small\",} 3.0",
                    "mall_order_kafka_durable_listener_batches_total{size=\"medium\",} 3.0",
                    "mall_order_kafka_durable_listener_batches_total{size=\"full\",} 1.0",
                    "mall_order_kafka_durable_listener_batches_total{size=\"large\",} 2.0",
                    "mall_order_kafka_durable_segment_fallbacks_total 8.0");
        } finally {
            registry.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedMetricsPreserveTheBusinessExceptionAndFirstUnconfirmedOffset(boolean registrationFails) {
        var service = mock(KafkaDurableOrderService.class);
        var registry = mock(MeterRegistry.class);
        var counter = mock(Counter.class);
        var metricFailure = new IllegalStateException("metric unavailable");
        if (registrationFails) {
            when(registry.counter(eq(LISTENER_BATCHES), eq("size"), anyString())).thenThrow(metricFailure);
            when(registry.counter(SEGMENT_FALLBACKS)).thenThrow(metricFailure);
        } else {
            when(registry.counter(eq(LISTENER_BATCHES), eq("size"), anyString())).thenReturn(counter);
            when(registry.counter(SEGMENT_FALLBACKS)).thenReturn(counter);
            doThrow(metricFailure).when(counter).increment();
        }
        var records = records(3);
        var failure = new DataAccessResourceFailureException("offline");
        when(service.consume(same(records.get(1).value()), eq(2), eq(11L), any())).thenThrow(failure);
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry);

        var thrown = assertThrows(BatchListenerFailedException.class, () -> listener.accept(records));

        assertEquals(1, thrown.getIndex());
        assertSame(failure, thrown.getCause());
        verify(counter, registrationFails ? never() : times(2)).increment();
        verify(service).consume(same(records.get(0).value()), eq(2), eq(10L), any());
        verify(service, never()).consume(same(records.get(2).value()), eq(2), eq(12L), any());
    }

    private static List<ConsumerRecord<String, SeckillOrderMessage>> records(int size) {
        return IntStream.range(0, size)
                .mapToObj(i -> new ConsumerRecord<>("topic", 2, 10L + i, "42", new SeckillOrderMessage()))
                .toList();
    }

    @Test
    void repeatedIdentityIsReconciledInPlaceAndFreshNeighborsStayBatched() {
        var service = mock(KafkaDurableOrderService.class);
        var rows = records(16);
        for (int i = 0; i < rows.size(); i++) {
            var message = rows.get(i).value();
            message.setActivityId(42L);
            message.setOrderId("order-" + i);
            message.setUserId(i == 8 ? 1L : i + 1L);
            message.setAllocationSlot(i + 1);
        }
        when(service.tryCreateBatch(any(), any())).thenReturn(false, true, true);
        var registry = new SimpleMeterRegistry();
        try {
            var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry);
            listener.accept(rows);
            var sequence = inOrder(service);
            sequence.verify(service).tryCreateBatch(eq(rows), any());
            sequence.verify(service).tryCreateBatch(eq(rows.subList(0, 8)), any());
            sequence.verify(service).consume(same(rows.get(8).value()), eq(2), eq(18L), any());
            sequence.verify(service).tryCreateBatch(eq(rows.subList(9, 16)), any());
            sequence.verifyNoMoreInteractions();
            assertEquals(1.0, registry.get("mall.order.kafka_durable.identity_splits").counter().count());
            when(service.tryCreateBatch(any(), any())).thenReturn(false, true);
            when(service.consume(same(rows.get(8).value()), eq(2), eq(18L), any()))
                    .thenThrow(new DataAccessResourceFailureException("unconfirmed"));
            var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
            assertEquals(8, failure.getIndex());
            verify(service, times(1)).tryCreateBatch(eq(rows.subList(9, 16)), any());
        } finally {
            registry.close();
        }
    }

    @Test
    void adjacentActivitiesStayInOffsetOrderAndDoNotForceASingleRowFallbackForTheWholePoll() {
        var service = mock(KafkaDurableOrderService.class);
        var records = records(16);
        for (int i = 0; i < records.size(); i++) {
            records.get(i).value().setActivityId(i / 4 % 2 == 0 ? 42L : 43L);
        }
        when(service.tryCreateBatch(any(), any())).thenReturn(true);
        var registry = new SimpleMeterRegistry();
        try {
            new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry).accept(records);
            var sequence = inOrder(service);
            for (int i = 0; i < records.size(); i += 4) {
                sequence.verify(service).tryCreateBatch(eq(records.subList(i, i + 4)), any());
            }
            sequence.verifyNoMoreInteractions();
            verify(service, never()).consume(any(), any(), any(), any());
            assertEquals(3.0, registry.get("mall.order.kafka_durable.activity_splits").counter().count());
            assertEquals(0.0, registry.get(SEGMENT_FALLBACKS).counter().count());
        } finally {
            registry.close();
        }
    }

    @Test
    void mixedPollKeepsTheFailedIndexAcrossActivityAndExtendedBoundaries() {
        var service = mock(KafkaDurableOrderService.class);
        var records = records(39);
        for (int i = 0; i < records.size(); i++) {
            records.get(i).value().setActivityId(i < 3 ? 42L : i < 33 ? 43L : 42L);
        }
        var failure = new DataAccessResourceFailureException("commit result unknown");
        when(service.tryCreateBatch(any(), any())).thenReturn(true, false, true, true).thenThrow(failure);
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), null, 32);
        var thrown = assertThrows(BatchListenerFailedException.class, () -> listener.accept(records));
        assertEquals(33, thrown.getIndex());
        assertSame(failure, thrown.getCause());
        var sequence = inOrder(service);
        sequence.verify(service).tryCreateBatch(eq(records.subList(0, 3)), any());
        sequence.verify(service).tryCreateBatch(eq(records.subList(3, 33)), any());
        sequence.verify(service).tryCreateBatch(eq(records.subList(3, 19)), any());
        sequence.verify(service).tryCreateBatch(eq(records.subList(19, 33)), any());
        sequence.verify(service).tryCreateBatch(eq(records.subList(33, 39)), any());
        sequence.verifyNoMoreInteractions();
        verify(service, never()).consume(any(), any(), any(), any());
    }

    @Test
    void malformedPayloadRemainsTheFirstUnconfirmedOffset() {
        var service = mock(KafkaDurableOrderService.class);
        var records = new java.util.ArrayList<>(records(6));
        records.set(2, new ConsumerRecord<>("topic", 2, 12, "42", null));
        when(service.tryCreateBatch(any(), any())).thenReturn(true);
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service));
        var thrown = assertThrows(BatchListenerFailedException.class, () -> listener.accept(records));
        assertEquals(2, thrown.getIndex());
        assertThat(thrown.getCause()).isInstanceOf(IllegalArgumentException.class);
        verify(service).tryCreateBatch(eq(records.subList(0, 2)), any());
        verify(service, never()).consume(any(), any(), any(), any());
    }

    @Test
    void orderedBatchRetriesFromTheFirstUnconfirmedOffset() {
        var service = mock(KafkaDurableOrderService.class);
        var listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service));
        var a = new SeckillOrderMessage();
        var b = new SeckillOrderMessage();
        var c = new SeckillOrderMessage();
        var records = List.of(new ConsumerRecord<>("topic", 2, 10L, "42", a),
                new ConsumerRecord<>("topic", 2, 11L, "42", b), new ConsumerRecord<>("topic", 2, 12L, "42", c));
        when(service.tryCreateBatch(eq(records), any())).thenThrow(new DataAccessResourceFailureException("offline")).thenReturn(false);
        assertEquals(0, assertThrows(BatchListenerFailedException.class, () -> listener.accept(records)).getIndex());
        verify(service, never()).consume(same(a), eq(2), eq(10L), any());
        when(service.consume(same(b), eq(2), eq(11L), any())).thenThrow(new DataAccessResourceFailureException("offline"));
        assertEquals(1, assertThrows(BatchListenerFailedException.class, () -> listener.accept(records)).getIndex());
        verify(service).consume(same(a), eq(2), eq(10L), any());
        verify(service, never()).consume(same(c), eq(2), eq(12L), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedHeadOfPartitionIsSoughtEvenAfterRepeatedDeserializationAndDatabaseFailures() {
        ConsumerFactory<Object, Object> consumerFactory = mock(ConsumerFactory.class);
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new KafkaConfig().kafkaDurableOrderListenerFactory(
                consumerFactory, mock(ConcurrentKafkaListenerContainerFactoryConfigurer.class), 0, 0, mock(MeterRegistry.class));
        factory.setConsumerFactory(consumerFactory);
        var container = factory.createContainer("orders");
        var properties = container.getContainerProperties();
        assertEquals(ContainerProperties.AckMode.RECORD, properties.getAckMode());
        assertEquals("false", properties.getKafkaConsumerProperties().getProperty("enable.auto.commit"));
        assertEquals(ErrorHandlingDeserializer.class.getName(), properties.getKafkaConsumerProperties().getProperty("value.deserializer"));
        var handler = container.getCommonErrorHandler();
        assertFalse(handler.isAckAfterHandle());
        Consumer<?, ?> consumer = mock(Consumer.class);
        MessageListenerContainer listener = mock(MessageListenerContainer.class);
        List<ConsumerRecord<?, ?>> records = List.of(
                new ConsumerRecord<>("orders", 0, 8L, "activity", "winner"),
                new ConsumerRecord<>("orders", 0, 9L, "activity", "loser"));
        for (Exception failure : List.of(new DataAccessResourceFailureException("offline"),
                new DeserializationException("invalid", new byte[0], false, null))) {
            for (int attempt = 0; attempt < 7; attempt++) {
                assertThrows(KafkaException.class, () -> handler.handleRemaining(failure, records, consumer, listener));
            }
        }
        verify(consumer, times(14)).seek(new TopicPartition("orders", 0), 8L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void configuresOptionalDurableOrderConcurrencyWithValidation() {
        runnerWithOrderYaml()
                .withPropertyValues(
                        "SECKILL_ADMISSION_MODE=redis-kafka-durable",
                        "mall.order.kafka-durable.batch-enabled=true",
                        "mall.order.kafka-durable.concurrency=4")
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var factory = (ConcurrentKafkaListenerContainerFactory<Object, Object>) context
                            .getBean("kafkaDurableOrderListenerFactory");
                    factory.setConsumerFactory(context.getBean(ConsumerFactory.class));
                    var container = factory.createContainer(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER);
                    assertEquals(4, container.getConcurrency());
                });
        var config = new KafkaConfig();
        assertThrows(IllegalArgumentException.class, () -> config.kafkaDurableOrderListenerFactory(
                mock(), mock(), 0, -1, mock(MeterRegistry.class)));
        assertThrows(IllegalArgumentException.class, () -> config.kafkaDurableOrderListenerFactory(
                mock(), mock(), 0, 9, mock(MeterRegistry.class)));
    }

    @Test
    void rejectsDisabledProtectionLowerReplicationOrMismatchedTopicsInOrderService() {
        for (String badProp : List.of(
                "mall.seckill.kafka-durable.enforce-topic-protection=false",
                "mall.seckill.kafka-durable.min-replication-factor=2",
                "mall.seckill.kafka-durable.min-in-sync-replicas=1",
                "mall.seckill.kafka-durable.topic=wrong-order-topic",
                "mall.seckill.kafka-durable.cancel-topic=wrong-cancel-topic")) {
            runnerWithOrderYaml()
                    .withPropertyValues("SECKILL_ADMISSION_MODE=redis-kafka-durable", badProp)
                    .run(context -> assertNotNull(context.getStartupFailure(), "Expected failure for " + badProp));
        }
    }
}
