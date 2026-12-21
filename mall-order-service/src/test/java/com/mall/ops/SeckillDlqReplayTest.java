package com.mall.ops;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.message.SeckillOrderMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class SeckillDlqReplayTest {
    private static final TopicPartition DLQ = new TopicPartition(CommonConstant.MQ_TOPIC_SECKILL_DLQ, 2);
    private static final String ID = "9223372036854775700";

    @Test
    void readsExactlyOneRetainedOffsetWithoutJoiningAGroup() {
        try (MockConsumer<byte[], byte[]> consumer = consumer()) {
            ConsumerRecord<byte[], byte[]> found = SeckillDlqReplay.read(consumer, DLQ.partition(), 9);
            assertEquals(9, found.offset());
            assertTrue(consumer.subscription().isEmpty());
            assertThrows(IllegalArgumentException.class, () -> SeckillDlqReplay.read(consumer, DLQ.partition(), 2));
            assertThrows(IllegalArgumentException.class, () -> SeckillDlqReplay.read(consumer, DLQ.partition(), 20));
        }
        try (MockConsumer<byte[], byte[]> consumer = consumer()) {
            assertThrows(IllegalArgumentException.class, () -> SeckillDlqReplay.read(consumer, DLQ.partition(), 8));
        }
    }

    private MockConsumer<byte[], byte[]> consumer() {
        MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.NONE);
        consumer.updateBeginningOffsets(Map.of(DLQ, 5L));
        consumer.updateEndOffsets(Map.of(DLQ, 20L));
        consumer.schedulePollTask(() -> consumer.addRecord(record(true)));
        return consumer;
    }

    @Test
    void previewAndRejectedConfirmationNeverOpenAProducer() throws Exception {
        ConsumerRecord<byte[], byte[]> source = record(true);
        SeckillDlqReplay.replay(source, null, () -> fail("preview opened a producer"));
        assertThrows(IllegalArgumentException.class, () -> SeckillDlqReplay.replay(source, "other", () -> fail("order mismatch")));
    }

    @Test
    void preservesBytesAndOnlyWhitelistedHeadersForEveryReplay() throws Exception {
        ConsumerRecord<byte[], byte[]> source = record(true);
        Node broker = new Node(0, "localhost", 9092);
        Node[] replicas = {broker};
        List<PartitionInfo> partitions = IntStream.rangeClosed(0, DLQ.partition()).mapToObj(i ->
                new PartitionInfo(CommonConstant.MQ_TOPIC_SECKILL, i, broker, replicas, replicas)).toList();
        Cluster cluster = new Cluster("test", List.of(broker), partitions, Set.of(), Set.of());
        for (int attempt = 0; attempt < 2; attempt++) {
            MockProducer<byte[], byte[]> producer = new MockProducer<>(cluster, true, null, new ByteArraySerializer(), new ByteArraySerializer());
            SeckillDlqReplay.replay(source, ID, () -> producer);
            assertEquals(1, producer.history().size());
            ProducerRecord<byte[], byte[]> replay = producer.history().get(0);
            assertEquals(CommonConstant.MQ_TOPIC_SECKILL, replay.topic());
            assertEquals(DLQ.partition(), replay.partition());
            assertArrayEquals(source.key(), replay.key());
            assertArrayEquals(source.value(), replay.value());
            assertArrayEquals(bytes("trace-42"), replay.headers().lastHeader(CommonConstant.TRACE_ID_HEADER).value());
            assertArrayEquals(bytes(SeckillOrderMessage.class.getName()), replay.headers().lastHeader("__TypeId__").value());
            assertArrayEquals(bytes("seckill-topic.DLQ/2/9"), replay.headers().lastHeader("mall-dlq-replay-source").value());
            assertNull(replay.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN));
        }
    }

    @Test
    void rejectsLegacyForeignAndMalformedRecordsBeforeSending() {
        assertRejected(record(false));
        ConsumerRecord<byte[], byte[]> source = record(true);
        source.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, bytes("other"));
        assertRejected(source);
        source = record(true);
        source.headers().remove(KafkaHeaders.DLT_ORIGINAL_PARTITION);
        assertRejected(source);
        source = record(true);
        source.headers().add("__TypeId__", bytes("untrusted.Type"));
        assertRejected(source);
        source = record(true);
        assertRejected(copy(source, bytes("other"), source.value()));
        assertRejected(copy(source, source.key(), bytes("{")));
        assertRejected(copy(source, source.key(), bytes("null")));
        source.headers().add(CommonConstant.TRACE_ID_HEADER, bytes("bad\ntrace"));
        assertRejected(source);
    }

    @Test
    void durableAndLegacyReplaysRemainOnTheirOwnStreams() throws Exception {
        var source = record(true);
        var sample = new SeckillOrderMessage();
        sample.setOrderId(ID);
        sample.setUserId(7L);
        sample.setQuantity(2);
        sample.setSeckillPrice(BigDecimal.TEN);
        sample.setDurableAdmission(true);
        sample.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        sample.setProductCode("sku");
        sample.setProductName("item");
        sample.setCreateTime(LocalDateTime.of(2026,1,2,3,4));
        try (var serializer = new JsonSerializer<SeckillOrderMessage>()) {
            byte[] value = serializer.serialize(CommonConstant.MQ_TOPIC_DURABLE_ORDER, sample);
            assertRejected(copy(source, source.key(), value));
            ConsumerRecord<byte[], byte[]> durable = new ConsumerRecord<>(CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ,2,9,source.key(),value);
            source.headers().forEach(durable.headers()::add);
            assertRejected(durable);
            durable.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC,bytes(CommonConstant.MQ_TOPIC_DURABLE_ORDER));
            SeckillDlqReplay.replay(durable,null,() -> fail("preview wrote a durable message"));
            var isolated = new ConsumerRecord<>(OrderFailureProtocol.RETRY_DLQ, 2, 9, source.key(), value);
            durable.headers().forEach(isolated.headers()::add);
            assertRejected(isolated);
            isolated.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, bytes(OrderFailureProtocol.RETRY_TOPIC));
            SeckillDlqReplay.replay(isolated, null, () -> fail("preview wrote an isolated order"));
            sample.setActivityId(99L);
            var wrongKind = copy(durable, source.key(), serializer.serialize(CommonConstant.MQ_TOPIC_DURABLE_ORDER,sample));
            assertRejected(wrongKind);
        }
    }

    @Test
    void propagatesAnUnconfirmedBrokerWrite() {
        MockProducer<byte[], byte[]> failure = new MockProducer<>(false, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> r) {
                var result = super.send(r);
                errorNext(new IllegalStateException("broker failure"));
                return result;
            }
        };
        assertThrows(ExecutionException.class, () -> SeckillDlqReplay.replay(record(true), ID, () -> failure));
    }

    private static void assertRejected(ConsumerRecord<byte[], byte[]> record) {
        assertThrows(IllegalArgumentException.class, () -> SeckillDlqReplay.replay(record, ID, () -> fail("invalid record")));
    }

    private static ConsumerRecord<byte[], byte[]> copy(ConsumerRecord<byte[], byte[]> source, byte[] key, byte[] value) {
        ConsumerRecord<byte[], byte[]> copy = new ConsumerRecord<>(source.topic(), source.partition(), source.offset(), key, value);
        source.headers().forEach(copy.headers()::add);
        return copy;
    }

    private static ConsumerRecord<byte[], byte[]> record(boolean tracked) {
        SeckillOrderMessage m = new SeckillOrderMessage();
        m.setOrderId(ID);
        m.setUserId(7L);
        m.setActivityId(42L);
        m.setStockBucket(2);
        m.setQuantity(1);
        m.setReservationTracked(tracked);
        m.setProductCode("sku");
        m.setProductName("item");
        m.setSeckillPrice(BigDecimal.ONE);
        m.setCreateTime(LocalDateTime.of(2026, 1, 2, 3, 4));
        m.setProducerSendMillis(1500L);
        RecordHeaders headers = new RecordHeaders();
        try (JsonSerializer<SeckillOrderMessage> serializer = new JsonSerializer<>()) {
            byte[] body = serializer.serialize(DLQ.topic(), headers, m);
            ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(DLQ.topic(), DLQ.partition(), 9L, bytes(ID), body);
            headers.forEach(record.headers()::add);
            record.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, bytes(CommonConstant.MQ_TOPIC_SECKILL));
            record.headers().add(KafkaHeaders.DLT_ORIGINAL_PARTITION, ByteBuffer.allocate(4).putInt(DLQ.partition()).array());
            record.headers().add(KafkaHeaders.DLT_ORIGINAL_OFFSET, ByteBuffer.allocate(8).putLong(703).array());
            record.headers().add(KafkaHeaders.DLT_EXCEPTION_FQCN, bytes("java.lang.IllegalStateException"));
            record.headers().add(CommonConstant.TRACE_ID_HEADER, bytes("trace-42"));
            return record;
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
