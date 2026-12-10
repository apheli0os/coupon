package com.mall.coupon.config;

import com.mall.common.ResultCode;
import com.mall.common.config.JacksonConfig;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.common.message.RefundCouponBinding;
import com.mall.coupon.consumer.OrderRefundedCouponConsumer;
import com.mall.coupon.domain.exception.RefundOrderConflict;
import com.mall.coupon.service.CouponSettlementService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.MethodKafkaListenerEndpoint;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.transaction.CannotCreateTransactionException;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RefundKafkaConfigTest {
    private static final TopicPartition SOURCE = new TopicPartition(CommonConstant.MQ_TOPIC_ORDER_REFUNDED, 0);
    private static final String KEY_DESERIALIZER = "key.deserializer";
    private static final String VALUE_DESERIALIZER = "value.deserializer";
    private static final String VALUE_SERIALIZER = "value.serializer";

    @Test
    void bootFactoryAndTemplateKeepTheirOriginalConfiguration() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(RefundKafkaConfig.class, KafkaTopicConfig.class, OrderRefundedCouponConsumer.class)
                .withBean(CouponSettlementService.class, () -> mock(CouponSettlementService.class))
                .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(KafkaAdmin.class, () -> mock(KafkaAdmin.class))
                .withPropertyValues("spring.kafka.listener.auto-startup=false", "spring.kafka.listener.type=batch",
                        "spring.kafka.listener.ack-mode=batch", "spring.kafka.listener.concurrency=3",
                        "spring.kafka.consumer.value-deserializer=" + JsonDeserializer.class.getName(),
                        "spring.kafka.producer.value-serializer=" + JsonSerializer.class.getName())
                .run(context -> {
                    assertNull(context.getStartupFailure());
                    var normal = context.getBean("kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
                    var refund = context.getBean("refundKafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
                    var normalKafka = context.getBean("kafkaTemplate", KafkaTemplate.class);
                    assertEquals(JsonSerializer.class, normalKafka.getProducerFactory().getConfigurationProperties().get(VALUE_SERIALIZER));
                    assertTrue(normal.isBatchListener());
                    assertEquals(ContainerProperties.AckMode.BATCH, normal.getContainerProperties().getAckMode());
                    assertEquals(JsonDeserializer.class, normal.getConsumerFactory().getConfigurationProperties().get(VALUE_DESERIALIZER));
                    assertFalse(refund.isBatchListener());
                    assertEquals(ContainerProperties.AckMode.RECORD, refund.getContainerProperties().getAckMode());
                    assertEquals("ByteArrayDeserializer", ((Class<?>) refund.getConsumerFactory()
                            .getConfigurationProperties().get(KEY_DESERIALIZER)).getSimpleName());
                    var listener = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(RefundKafkaConfig.LISTENER_ID);
                    assertNotNull(listener);
                    assertFalse(listener.isAutoStartup());
                    assertFalse(listener.isRunning());
                    var topics = context.getBeansOfType(org.apache.kafka.clients.admin.NewTopic.class);
                    assertEquals(topics.get("orderRefundedTopic").numPartitions(), topics.get("orderRefundedCouponDlqTopic").numPartitions());
                });
    }

    @Test
    void converterRejectsTypeShapeAndIdentifiersBeforeCallingTheListener() {
        var converter = new RefundRecordConverter();
        var typeMismatch = record(0, "a", body("a"));
        typeMismatch.headers().add(AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, utf8("com.mall.common.message.OrderPaidMessage"));
        assertInvalid(converter, typeMismatch, "wrong_type");
        assertInvalid(converter, record(0, "a", null), "missing_value");
        assertInvalid(converter, record(0, "a", utf8("null")), "wrong_shape");
        assertInvalid(converter, record(0, "a", utf8("{}{}")), "invalid_json");
        assertInvalid(converter, record(0, "a", utf8("{\"userId\":9,\"orderId\":\"a\"}")), "invalid_identifiers");
        assertInvalid(converter, record(0, "a", utf8("{\"userId\":9,\"orderId\":13,\"refundId\":\"a\"}")), "invalid_identifiers");
        assertInvalid(converter, record(0, "a", utf8("{\"userId\":9,\"orderId\":\"a\",\"refundId\":13}")), "invalid_identifiers");
        var typed = record(0, "a", body("a"));
        typed.headers().add(AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, utf8(OrderRefundedMessage.class.getName()));
        assertEquals("a", converter.extractAndConvertValue(typed, OrderRefundedMessage.class).getOrderId());
    }

    @Test
    void acceptsBothRealKafkaAndApplicationMapperIdsWithoutRoundingOrRewritingBytes() throws Exception {
        var converter = new RefundRecordConverter();
        var event = refund(Long.MAX_VALUE, "00013", "refund-00013");
        try (var serializer = new JsonSerializer<OrderRefundedMessage>()) {
            byte[] kafkaBytes = serializer.serialize(SOURCE.topic(), event);
            byte[] appBytes = applicationBytes(event);
            assertTrue(new String(kafkaBytes, StandardCharsets.UTF_8).contains("\"userId\":9223372036854775807"));
            assertTrue(new String(appBytes, StandardCharsets.UTF_8).contains("\"userId\":\"9223372036854775807\""));
            assertTrue(new String(kafkaBytes, StandardCharsets.UTF_8).contains("\"couponId\":42"));
            assertTrue(new String(appBytes, StandardCharsets.UTF_8).contains("\"couponId\":\"42\""));
            for (byte[] bytes : List.of(kafkaBytes, appBytes)) {
                byte[] original = bytes.clone();
                assertEquals(event, converter.extractAndConvertValue(record(0, "00013", bytes), OrderRefundedMessage.class));
                assertArrayEquals(original, bytes);
            }
        }
    }

    @Test
    void rejectsOutOfRangeAndNonCanonicalIds() {
        var converter = new RefundRecordConverter();
        for (String token : List.of("9223372036854775808", "\"9223372036854775808\"", "0", "\"0\"", "-1", "\"-1\"",
                "1.0", "1e0", "\"1.0\"", "\"1e0\"", "true", "false", "null", "\"\"", "\" \"", "\"01\"", "\"+1\"",
                "\" 1\"", "\"1 \"", "\"\\u0661\"", "\"1_0\"")) {
            byte[] body = utf8("{\"userId\":" + token + ",\"orderId\":\"a\",\"refundId\":\"a\"}");
            assertInvalid(converter, record(0, "a", body), "invalid_identifiers");
            assertInvalid(converter, record(0, "a", binding(",\"couponBound\":true,\"couponId\":" + token)), "invalid_identifiers");
        }
    }

    @Test
    void distinguishesOmittedBindingFromExplicitNoCouponAndRejectsInconsistentShapes() {
        var converter = new RefundRecordConverter();
        var rolling = converter.extractAndConvertValue(record(0, "a", body("a")), OrderRefundedMessage.class);
        assertNull(rolling.getCouponBound());
        assertNull(rolling.getCouponId());
        for (String fields : List.of(",\"couponBound\":false", ",\"couponBound\":false,\"couponId\":null")) {
            var noCoupon = converter.extractAndConvertValue(record(0, "a", binding(fields)), OrderRefundedMessage.class);
            assertEquals(false, noCoupon.getCouponBound());
            assertNull(noCoupon.getCouponId());
        }
        for (String fields : List.of(",\"couponId\":null", ",\"couponId\":1", ",\"couponBound\":null", ",\"couponBound\":1",
                ",\"couponBound\":\"true\"", ",\"couponBound\":true", ",\"couponBound\":false,\"couponId\":1")) {
            assertInvalid(converter, record(0, "a", binding(fields)), "invalid_identifiers");
        }
    }

    @Test
    void onePollContinuesAfterThePoisonRecordHasAnAcknowledgedDeadLetter() throws Exception {
        var poison = new byte[]{(byte) 0xff, 0x00, 0x01};
        var consumer = new RefundPoll(List.of(record(0, "a", body("a")), record(1, "b", poison),
                record(2, "c", applicationBytes(refund(9L, "c", "c")))));
        var settlements = mock(CouponSettlementService.class);
        var meters = new SimpleMeterRegistry();
        try (var producer = new RefundProducer(false);
             var publisher = publisher(producer, meters)) {
            var listener = createContainer(consumer, settlements, publisher, meters);
            listener.start();
            try {
                await().atMost(Duration.ofSeconds(10)).until(() -> !producer.history().isEmpty());
                assertEquals(1, consumer.committed.get());
                var dead = producer.history().get(0);
                assertEquals(CommonConstant.MQ_TOPIC_COUPON_ORDER_REFUNDED_DLQ, dead.topic());
                assertEquals(0, dead.partition());
                assertArrayEquals(poison, dead.value());
                assertArrayEquals(utf8("b"), dead.key());
                assertArrayEquals(utf8(SOURCE.topic()), dead.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value());
                assertArrayEquals(utf8(CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED),
                        dead.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP).value());
                assertEquals(1, ByteBuffer.wrap(dead.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET).value()).getLong());
                assertTrue(producer.errorNext(new org.apache.kafka.common.KafkaException("no ACK")));
                await().atMost(Duration.ofSeconds(10)).until(() -> producer.history().size() > 1);
                assertEquals(1, consumer.committed.get());
                verify(settlements, never()).refundPaidOrder(9, "c", "c", RefundCouponBinding.bound(42L));
                assertTrue(producer.completeNext());
                await().atMost(Duration.ofSeconds(10)).until(() -> consumer.committed.get() == 3);
                verify(settlements).refundPaidOrder(9, "a", "a", RefundCouponBinding.unspecified());
                verify(settlements).refundPaidOrder(9, "c", "c", RefundCouponBinding.bound(42L));
                assertEquals(1, meters.counter("mall.coupon.refund.dlq", "reason", "invalid_json", "result", "failed").count());
                assertEquals(1, meters.counter("mall.coupon.refund.dlq", "reason", "invalid_json", "result", "ack").count());
            } finally {
                listener.stop();
            }
        }
    }

    @Test
    void orderConflictHasABudgetAndInfrastructureDoesNot() throws Exception {
        var consumer = new RefundPoll(List.of(record(0, "db", applicationBytes(refund(9L, "db", "db"))),
                record(1, "conflict", body("conflict"))));
        var settlements = mock(CouponSettlementService.class);
        doThrow(new CannotCreateTransactionException("database unavailable"))
                .doThrow(new CannotCreateTransactionException("database unavailable"))
                .doThrow(new CannotCreateTransactionException("database unavailable"))
                .doThrow(new CannotCreateTransactionException("database unavailable"))
                .doNothing().when(settlements).refundPaidOrder(9, "db", "db", RefundCouponBinding.bound(42L));
        doThrow(new RefundOrderConflict(ResultCode.ORDER_STATUS_INVALID))
                .when(settlements).refundPaidOrder(eq(9L), eq("conflict"), anyString(), eq(RefundCouponBinding.unspecified()));
        var meters = new SimpleMeterRegistry();
        try (var producer = new RefundProducer(true);
             var publisher = publisher(producer, meters)) {
            var listener = createContainer(consumer, settlements, publisher, meters);
            listener.start();
            try {
                await().atMost(Duration.ofSeconds(15)).until(() -> consumer.committed.get() == 2);
                verify(settlements, times(5)).refundPaidOrder(9, "db", "db", RefundCouponBinding.bound(42L));
                verify(settlements, times(3)).refundPaidOrder(9, "conflict", "conflict", RefundCouponBinding.unspecified());
                assertEquals(1, producer.history().size());
                assertArrayEquals(body("conflict"), producer.history().get(0).value());
                assertArrayEquals(utf8("order_conflict"),
                        producer.history().get(0).headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE).value());
            } finally {
                listener.stop();
            }
        }
    }

    private static OrderRefundedMessage refund(long user, String order, String refund) {
        var event = new OrderRefundedMessage();
        event.setUserId(user);
        event.setOrderId(order);
        event.setRefundId(refund);
        event.setCouponBound(true);
        event.setCouponId(42L);
        return event;
    }

    private static byte[] applicationBytes(OrderRefundedMessage event) throws Exception {
        var builder = Jackson2ObjectMapperBuilder.json();
        new JacksonConfig().longToStringCustomizer().customize(builder);
        return builder.build().writeValueAsBytes(event);
    }

    private static void assertInvalid(RefundRecordConverter converter, ConsumerRecord<byte[], byte[]> record, String reason) {
        assertEquals(reason, assertThrows(RefundRecordConverter.InvalidRefundRecord.class,
                () -> converter.extractAndConvertValue(record, OrderRefundedMessage.class)).getMessage());
    }

    @SuppressWarnings("unchecked")
    private static RefundDeadLetterPublisher publisher(MockProducer<byte[], byte[]> producer, SimpleMeterRegistry meters) {
        ProducerFactory<byte[], byte[]> producers = mock(ProducerFactory.class);
        when(producers.createProducer()).thenReturn(producer);
        return new RefundDeadLetterPublisher(producers, meters);
    }

    @SuppressWarnings("unchecked")
    private static org.springframework.kafka.listener.MessageListenerContainer createContainer(
            RefundPoll consumer, CouponSettlementService settlements, RefundDeadLetterPublisher publisher, SimpleMeterRegistry meters)
            throws Exception {
        var configurer = new ConcurrentKafkaListenerContainerFactoryConfigurer();
        var properties = new KafkaProperties();
        properties.getListener().setPollTimeout(Duration.ofMillis(5));
        org.springframework.test.util.ReflectionTestUtils.setField(configurer, "properties", properties);
        var factory = new RefundKafkaConfig().refundKafkaListenerContainerFactory(
                new DefaultKafkaConsumerFactory<>(Map.of()), configurer, publisher, meters);
        ConsumerFactory<byte[], byte[]> consumers = mock(ConsumerFactory.class);
        when(consumers.createConsumer(any(), any(), any(), any())).thenReturn(consumer);
        factory.setConsumerFactory((ConsumerFactory<Object, Object>) (ConsumerFactory<?, ?>) consumers);
        var invocations = new DefaultMessageHandlerMethodFactory();
        invocations.afterPropertiesSet();
        var endpoint = new MethodKafkaListenerEndpoint<Object, Object>();
        endpoint.setId("test-refunds");
        endpoint.setGroupId(CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED);
        endpoint.setTopics(SOURCE.topic());
        endpoint.setBean(new OrderRefundedCouponConsumer(settlements));
        endpoint.setMethod(OrderRefundedCouponConsumer.class.getMethod("accept", OrderRefundedMessage.class));
        endpoint.setMessageHandlerMethodFactory(invocations);
        return factory.createListenerContainer(endpoint);
    }

    private static ConsumerRecord<byte[], byte[]> record(long offset, String key, byte[] value) {
        return new ConsumerRecord<>(SOURCE.topic(), SOURCE.partition(), offset, utf8(key), value);
    }

    private static byte[] body(String id) {
        return utf8("{\"userId\":9,\"orderId\":\"" + id + "\",\"refundId\":\"" + id + "\"}");
    }

    private static byte[] binding(String fields) {
        return utf8("{\"userId\":9,\"orderId\":\"a\",\"refundId\":\"a\"" + fields + "}");
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static class RefundProducer extends MockProducer<byte[], byte[]> {
        RefundProducer(boolean complete) {
            super(complete, new ByteArraySerializer(), new ByteArraySerializer());
        }

        @Override
        public void close(Duration timeout) {
        }
    }

    private static class RefundPoll extends MockConsumer<byte[], byte[]> {
        private final List<ConsumerRecord<byte[], byte[]>> records;
        private final AtomicLong committed = new AtomicLong();

        RefundPoll(List<ConsumerRecord<byte[], byte[]>> records) {
            super(OffsetResetStrategy.EARLIEST);
            this.records = records;
            schedulePollTask(() -> {
                updateBeginningOffsets(Map.of(SOURCE, 0L));
                rebalance(List.of(SOURCE));
            });
        }

        @Override
        public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
            if (assignment().contains(SOURCE) && !paused().contains(SOURCE)) {
                long nextOffset = position(SOURCE);
                records.stream().filter(record -> record.offset() >= nextOffset).forEach(this::addRecord);
            }
            return super.poll(timeout);
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
            super.commitSync(offsets, timeout);
            committed.set(offsets.get(SOURCE).offset());
        }
    }
}
