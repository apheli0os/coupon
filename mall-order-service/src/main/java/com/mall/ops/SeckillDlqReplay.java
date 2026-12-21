package com.mall.ops;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderFailureProtocol;
import com.mall.common.constants.RedisKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.TraceIdSupport;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.JacksonUtils;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;

import java.io.IOException;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public final class SeckillDlqReplay {
    private static final Logger log = LoggerFactory.getLogger(SeckillDlqReplay.class);
    private static final String TYPE_HEADER = AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME;
    private static final String ORIGIN_HEADER = "mall-dlq-replay-source";
    private static final String SOURCE = CommonConstant.MQ_TOPIC_SECKILL_DLQ;
    private static final String TARGET = CommonConstant.MQ_TOPIC_SECKILL;
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(10);
    private static final ObjectReader MESSAGE = JacksonUtils.enhancedObjectMapper()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .readerFor(SeckillOrderMessage.class)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT);

    private SeckillDlqReplay() {
    }

    public static void main(String[] args) throws Exception {
        String source = args.length == 0 ? SOURCE : switch (args[0]) {
            case "--durable" -> CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ;
            case "--isolated" -> OrderFailureProtocol.RETRY_DLQ;
            default -> SOURCE;
        };
        if (!SOURCE.equals(source)) {
            args = Arrays.copyOfRange(args, 1, args.length);
        }
        if (args.length != 3 && (args.length != 5 || !"--execute".equals(args[3]))) {
            throw new IllegalArgumentException("Usage: SeckillDlqReplay [--durable|--isolated] client.properties partition offset"
                    + " [--execute expectedOrderId]");
        }
        int partition = Integer.parseInt(args[1]);
        long offset = Long.parseLong(args[2]);
        require(partition >= 0 && offset >= 0, "Partition and offset must be non-negative");
        Properties connection = new Properties();
        try (Reader reader = Files.newBufferedReader(Path.of(args[0]), StandardCharsets.UTF_8)) {
            connection.load(reader);
        }
        require(connection.containsKey("bootstrap.servers"), "Missing bootstrap.servers");
        for (String key : connection.stringPropertyNames()) {
            require(key.equals("bootstrap.servers") || key.equals("security.protocol") || key.startsWith("ssl.")
                    || key.startsWith("sasl."), "Only Kafka connection properties are allowed");
        }
        Properties readerConfig = new Properties();
        readerConfig.putAll(connection);
        readerConfig.setProperty("enable.auto.commit", "false");
        readerConfig.setProperty("auto.offset.reset", "none");
        readerConfig.setProperty("allow.auto.create.topics", "false");
        readerConfig.setProperty("isolation.level", "read_committed");
        readerConfig.setProperty("max.poll.records", "1");
        readerConfig.setProperty("max.partition.fetch.bytes", "65536");
        try (Consumer<byte[], byte[]> consumer = new KafkaConsumer<>(readerConfig, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            ConsumerRecord<byte[], byte[]> record = read(consumer,
                    new TopicPartition(source, partition), offset);
            replay(record, args.length == 5 ? args[4] : null, () -> newProducer(connection));
        }
    }

    private static Producer<byte[], byte[]> newProducer(Properties connection) {
        Properties writerConfig = new Properties();
        writerConfig.putAll(connection);
        writerConfig.setProperty("acks", "all");
        writerConfig.setProperty("enable.idempotence", "true");
        writerConfig.setProperty("max.block.ms", "10000");
        writerConfig.setProperty("delivery.timeout.ms", "15000");
        writerConfig.setProperty("request.timeout.ms", "10000");
        return new KafkaProducer<>(writerConfig, new ByteArraySerializer(), new ByteArraySerializer());
    }

    static ConsumerRecord<byte[], byte[]> read(Consumer<byte[], byte[]> consumer, int partition, long offset) {
        return read(consumer, new TopicPartition(SOURCE, partition), offset);
    }

    static ConsumerRecord<byte[], byte[]> read(Consumer<byte[], byte[]> consumer, TopicPartition source, long offset) {
        List<TopicPartition> assignment = List.of(source);
        consumer.assign(assignment);
        long first = consumer.beginningOffsets(assignment, READ_TIMEOUT).get(source);
        long end = consumer.endOffsets(assignment, READ_TIMEOUT).get(source);
        require(first <= offset && offset < end, "DLQ offset outside retained, readable range [" + first + ", " + end + ")");
        consumer.seek(source, offset);
        long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(250)).records(source)) {
                require(record.offset() == offset, "Requested offset has no readable record");
                return record;
            }
        }
        throw new IllegalStateException("Timed out reading the specified DLQ record");
    }

    static void replay(ConsumerRecord<byte[], byte[]> record, String expectedId,
                       Supplier<Producer<byte[], byte[]>> producerFactory) throws Exception {
        String target = switch (record.topic()) {
            case CommonConstant.MQ_TOPIC_DURABLE_ORDER_DLQ -> CommonConstant.MQ_TOPIC_DURABLE_ORDER;
            case OrderFailureProtocol.RETRY_DLQ -> OrderFailureProtocol.RETRY_TOPIC;
            case SOURCE -> TARGET;
            default -> throw new IllegalArgumentException("Unexpected source topic");
        };
        boolean durable = !TARGET.equals(target);
        require(target.equals(headerText(record, KafkaHeaders.DLT_ORIGINAL_TOPIC)), "Unexpected original topic");
        byte[] partition = header(record, KafkaHeaders.DLT_ORIGINAL_PARTITION);
        byte[] offset = header(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        require(partition != null && partition.length == Integer.BYTES && ByteBuffer.wrap(partition).getInt() == record.partition(),
                "Missing or mismatched original partition");
        if (offset == null || offset.length != Long.BYTES) {
            throw new IllegalArgumentException("Invalid original offset");
        }
        long originalOffset = ByteBuffer.wrap(offset).getLong();
        require(originalOffset >= 0, "Invalid original offset");
        String sourcePosition = record.topic() + "/" + record.partition() + "/" + record.offset();
        String exception = headerText(record, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);
        if (exception == null) {
            exception = headerText(record, KafkaHeaders.DLT_EXCEPTION_FQCN);
        }
        log.info("DLQ_RECORD source={} original={}/{}/{} exception={}", sourcePosition, target, record.partition(),
                originalOffset, exception != null && exception.matches("[\\w.$]{1,256}") ? exception : "-");
        require(SeckillOrderMessage.class.getName().equals(headerText(record, TYPE_HEADER)), "Unsupported message type");
        SeckillOrderMessage message = checkedMessage(record, durable);
        String trace = headerText(record, CommonConstant.TRACE_ID_HEADER);
        require(trace == null || trace.equals(trace.trim()) && TraceIdSupport.isValid(trace), "Invalid trace header");
        log.info("PREVIEW source={} orderId={} activityId={} bucket={} traceId={}",
                sourcePosition, message.getOrderId(), message.getActivityId(), message.getStockBucket(), trace);
        if (expectedId == null) {
            return;
        }
        require(expectedId.equals(message.getOrderId()), "Confirmation orderId differs from DLQ record");
        ProducerRecord<byte[], byte[]> outbound = new ProducerRecord<>(target, record.partition(), record.key(), record.value());
        outbound.headers().add(TYPE_HEADER, header(record, TYPE_HEADER));
        if (trace != null) {
            outbound.headers().add(CommonConstant.TRACE_ID_HEADER, header(record, CommonConstant.TRACE_ID_HEADER));
        }
        outbound.headers().add(ORIGIN_HEADER, sourcePosition.getBytes(StandardCharsets.UTF_8));
        log.info("REPLAY_ATTEMPT source={} orderId={}", sourcePosition, expectedId);
        try (Producer<byte[], byte[]> producer = producerFactory.get()) {
            RecordMetadata receipt = producer.send(outbound).get(20, TimeUnit.SECONDS);
            require(receipt.hasOffset() && target.equals(receipt.topic()) && receipt.partition() == record.partition(),
                    "Unexpected broker receipt");
            log.info("BROKER_ACK source={} orderId={} target={}/{}/{}", sourcePosition, expectedId,
                    receipt.topic(), receipt.partition(), receipt.offset());
        } catch (Exception failure) {
            log.error("REPLAY_UNCONFIRMED source={} orderId={} failure={}", sourcePosition, expectedId, failure.getClass().getSimpleName());
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw failure;
        }
    }

    private static SeckillOrderMessage checkedMessage(ConsumerRecord<byte[], byte[]> record, boolean durable) {
        require(record.value() != null && record.value().length <= 65536, "Missing or oversized JSON payload");
        SeckillOrderMessage m;
        try {
            m = MESSAGE.readValue(record.value());
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid order JSON: " + failure.getClass().getSimpleName());
        }
        if (m == null) {
            throw new IllegalArgumentException("Missing order JSON");
        }
        require(m.getOrderId() != null && m.getOrderId().matches("[A-Za-z0-9_-]{1,64}")
                && Arrays.equals(record.key(), m.getOrderId().getBytes(StandardCharsets.UTF_8)), "Invalid order identity or Kafka key");
        require(m.getUserId() != null && m.getUserId() > 0 && m.getQuantity() != null && m.getQuantity() > 0, "Invalid user or quantity");
        require(durable == Boolean.TRUE.equals(m.getDurableAdmission()), "Payload belongs to another admission protocol");
        if (durable && Integer.valueOf(SeckillOrderMessage.ORDINARY_STOCK).equals(m.getStockBucket())) {
            require(m.getActivityId() == null, "Ordinary purchase must have no activity");
        } else {
            require(m.getActivityId() != null && m.getActivityId() > 0 && m.getQuantity() == 1, "Invalid campaign order");
            if (durable) {
                require(Integer.valueOf(SeckillOrderMessage.DURABLE_STOCK_BUCKET).equals(m.getStockBucket()), "Invalid durable reservation");
            } else {
                require(Boolean.TRUE.equals(m.getReservationTracked()) && m.getStockBucket() != null
                        && m.getStockBucket() >= 0 && m.getStockBucket() < RedisKey.SECKILL_STOCK_BUCKETS, "Invalid legacy reservation");
            }
        }
        require(m.getProductCode() != null && !m.getProductCode().isBlank() && m.getProductName() != null && !m.getProductName().isBlank()
                && m.getSeckillPrice() != null && m.getSeckillPrice().signum() >= 0 && m.getCreateTime() != null, "Incomplete order snapshot");
        return m;
    }

    private static String headerText(ConsumerRecord<byte[], byte[]> record, String name) {
        byte[] value = header(record, name);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private static byte[] header(ConsumerRecord<byte[], byte[]> record, String name) {
        Header value = record.headers().lastHeader(name);
        return value == null ? null : value.value();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
