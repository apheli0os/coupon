package com.mall.coupon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.OrderRefundedMessage;
import com.mall.coupon.config.RefundDeadLetterPublisher;
import com.mall.coupon.config.RefundKafkaConfig;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponSettlement;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponSettlementMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponService;
import com.mall.coupon.service.CouponSettlementService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Utils;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerPostProcessor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.stream.StreamSupport;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;

final class CouponRefundKafkaFixture implements AutoCloseable {
    private static final String SOURCE = CommonConstant.MQ_TOPIC_ORDER_REFUNDED;
    private static final String DLQ = CommonConstant.MQ_TOPIC_COUPON_ORDER_REFUNDED_DLQ;
    private static final String GROUP = CommonConstant.MQ_GROUP_COUPON_ORDER_REFUNDED;
    private static final long REFUND_FIXTURE_TEMPLATE = 94001L;
    private static final int RAW_PRODUCER_MAX_REQUEST_BYTES = 1_048_576;
    private static final int A2_POISON_BYTES = 16_384;
    private static final int A2_REJECTED_DLQ_MAX_BYTES = 1_024;
    private static final Duration TIMEOUT = Duration.ofSeconds(35);
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(CouponRefundKafkaFixture.class);

    private final Admin admin;
    private final KafkaProducer<byte[], byte[]> raw;
    private final String bootstrap;
    private final CouponSettlementMapper settlements;
    private final UserCouponMapper wallets;
    private final CouponSettlementService settlementService;
    private final CouponService couponService;
    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final JdbcTemplate jdbc;
    private final MeterRegistry meters;
    private final KafkaTemplate<String, Object> regular;
    private final MessageListenerContainer listener;
    private final ConcurrentKafkaListenerContainerFactory<Object, Object> factory;
    private final RefundDeadLetterPublisher deadLetters;

    @SuppressWarnings("unchecked")
    CouponRefundKafkaFixture(ApplicationContext context, String bootstrap) {
        this.bootstrap = bootstrap;
        admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
        raw = new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                        ProducerConfig.ACKS_CONFIG, "all", ProducerConfig.MAX_REQUEST_SIZE_CONFIG, RAW_PRODUCER_MAX_REQUEST_BYTES,
                        ProducerConfig.COMPRESSION_TYPE_CONFIG, "none"),
                new ByteArraySerializer(), new ByteArraySerializer());
        settlements = context.getBean(CouponSettlementMapper.class);
        wallets = context.getBean(UserCouponMapper.class);
        settlementService = context.getBean(CouponSettlementService.class);
        couponService = context.getBean(CouponService.class);
        redis = context.getBean(StringRedisTemplate.class);
        json = context.getBean(ObjectMapper.class);
        jdbc = context.getBean(JdbcTemplate.class);
        meters = context.getBean(MeterRegistry.class);
        regular = (KafkaTemplate<String, Object>) context.getBean("kafkaTemplate");
        listener = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(RefundKafkaConfig.LISTENER_ID);
        factory = context.getBean("refundKafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
        deadLetters = context.getBean(RefundDeadLetterPublisher.class);
    }

    void verifyPoisonRecords() throws Exception {
        verifyPoison(94100, "missing", bytes("{\"userId\":94102,\"orderId\":\"w1-missing-b\"}"),
                "invalid_identifiers", 0);
        verifyPoison(94200, "raw", new byte[]{(byte) 0xff, 0x00, 0x01}, "invalid_json", 1);
    }

    private void verifyPoison(long base, String label, byte[] malformed, String reason, int partition) throws Exception {
        Hold first = hold(base + 1, "w1-" + label + "-a", null, false, true);
        Hold last = hold(base + 3, "w1-" + label + "-c", 81L, false, true);
        String badKey = "w1-" + label + "-b";
        listener.stop();
        long dlqStart = end(DLQ, partition);
        var a = send(partition, first);
        var b = send(partition, badKey, malformed, OrderRefundedMessage.class);
        var c = send(partition, last);
        assertEquals(a.offset() + 1, b.offset());
        assertEquals(b.offset() + 1, c.offset());
        listener.start();
        awaitCommit(c);
        assertReturned(first);
        assertReturned(last);
        assertEquals(dlqStart + 1, end(DLQ, partition));
        assertDeadLetter(readDlq(partition, dlqStart), b, badKey, malformed, reason);
        var returned = wallet(last).getUpdateTime();
        var receipt = row(last).getUpdateTime();
        awaitLaterDatabaseTime(receipt, returned);
        awaitCommit(send(partition, last));
        assertEquals(returned, wallet(last).getUpdateTime());
        assertEquals(receipt, row(last).getUpdateTime());
    }

    void verifyDeadLetterFailureAndRedelivery() throws Exception {
        int partition = 0;
        Hold later = hold(94301, "w1-dlq-later", null, false, true);
        Hold otherPartition = hold(94302, "w1-dlq-other", 81L, false, true);
        byte[] poison = new byte[A2_POISON_BYTES];
        new Random(94301L).nextBytes(poison);
        poison[0] = '!';
        String badKey = "w1-dlq-bad";
        long dlqStart = end(DLQ, partition);
        double priorFailures = invalidJsonDlqWriteFailures();
        listener.stop();
        var originalLimit = topicMessageLimit(DLQ);
        int restoredLimit = Integer.parseInt(originalLimit.value());
        assertA2PayloadFitsUnrestrictedProducersAndTopics(restoredLimit);
        try {
            changeDlqLimit(Integer.toString(A2_REJECTED_DLQ_MAX_BYTES), ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG);
            var b = send(partition, badKey, poison, OrderRefundedMessage.class);
            var c = send(partition, later);
            var healthyOther = send(1, otherPartition);
            var acceptedSource = readAt(SOURCE, partition, b.offset());
            assertArrayEquals(poison, acceptedSource.value());
            assertArrayEquals(bytes(badKey), acceptedSource.key());
            var oversizedDlqProbe = new ProducerRecord<>(DLQ, partition, bytes(badKey), poison);
            var brokerError = assertThrows(ExecutionException.class, () -> raw.send(oversizedDlqProbe).get(10, TimeUnit.SECONDS));
            assertInstanceOf(RecordTooLargeException.class, brokerError.getCause());
            long acknowledgedBeforeRestart;
            try (var fault = new CommitWindow(b, listener, factory)) {
                listener.start();
                awaitCommit(healthyOther);
                assertReturned(otherPartition);
                await().alias("DLQ publisher observes the broker record size rejection").atMost(TIMEOUT)
                        .until(() -> invalidJsonDlqWriteFailures() > priorFailures);
                long rejectedCommit = committed(b);
                long rejectedDlqEnd = end(DLQ, partition);
                logA2("broker-rejected-RecordTooLargeException", b, rejectedCommit, rejectedDlqEnd, A2_REJECTED_DLQ_MAX_BYTES);
                assertTrue(rejectedCommit <= b.offset());
                assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(later).getStatus());
                assertEquals(CouponEnums.COUPON_USED, wallet(later).getStatus());
                assertEquals(dlqStart, rejectedDlqEnd);
                changeDlqLimit(originalLimit.value(), originalLimit.source());
                fault.stopAtAttempt();
                long acknowledgedCommit = committed(b);
                acknowledgedBeforeRestart = end(DLQ, partition);
                logA2("dlq-ack-before-source-commit", b, acknowledgedCommit, acknowledgedBeforeRestart, restoredLimit);
                assertTrue(acknowledgedCommit <= b.offset());
                assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(later).getStatus());
                assertEquals(CouponEnums.COUPON_USED, wallet(later).getStatus());
                assertEquals(dlqStart + 1, acknowledgedBeforeRestart);
                assertDeadLetter(readDlq(partition, dlqStart), b, badKey, poison, "invalid_json");
            }
            listener.start();
            awaitCommit(c);
            assertReturned(later);
            long recoveredDlqEnd = end(DLQ, partition);
            logA2("source-redelivery-complete", b, committed(c), recoveredDlqEnd, restoredLimit);
            assertEquals(dlqStart + 2, recoveredDlqEnd);
            assertDeadLetter(readDlq(partition, acknowledgedBeforeRestart), b, badKey, poison, "invalid_json");
        } finally {
            changeDlqLimit(originalLimit.value(), originalLimit.source());
        }
    }

    private void assertA2PayloadFitsUnrestrictedProducersAndTopics(int dlqLimit) throws Exception {
        var producerFactory = (ProducerFactory<?, ?>) ReflectionTestUtils.getField(deadLetters, "producers");
        assertNotNull(producerFactory);
        var config = producerFactory.getConfigurationProperties();
        int dlqProducerLimit = Integer.parseInt(config.get(ProducerConfig.MAX_REQUEST_SIZE_CONFIG).toString());
        int sourceLimit = Integer.parseInt(topicMessageLimit(SOURCE).value());
        assertEquals("none", config.getOrDefault(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none"));
        assertTrue(A2_POISON_BYTES >= 8 * A2_REJECTED_DLQ_MAX_BYTES);
        assertTrue(A2_POISON_BYTES * 4 <= Math.min(Math.min(sourceLimit, dlqLimit),
                Math.min(RAW_PRODUCER_MAX_REQUEST_BYTES, dlqProducerLimit)));
        log.info("Refund A2 byte limits payload={} rejectedDlqTopic={} sourceTopic={} restoredDlqTopic={} rawProducer={} dlqProducer={}",
                A2_POISON_BYTES, A2_REJECTED_DLQ_MAX_BYTES, sourceLimit, dlqLimit, RAW_PRODUCER_MAX_REQUEST_BYTES, dlqProducerLimit);
    }

    private static void logA2(String phase, RecordMetadata b, long committed, long dlqEnd, int dlqLimit) {
        log.info("Refund A2 phase={} source={}/{}@{} sourceCommitted={} dlq={}/{} dlqEnd={} payloadBytes={} dlqMaxMessageBytes={}",
                phase, b.topic(), b.partition(), b.offset(), committed, DLQ, b.partition(), dlqEnd, A2_POISON_BYTES, dlqLimit);
    }

    void verifyDatabaseFailureAndRedelivery() throws Exception {
        Hold hold = hold(94401, "w1-db-window", 81L, false, true);
        byte[] payload = json.writeValueAsBytes(refund(hold));
        long dlqStart = end(DLQ, 1);
        double priorFailures = counter("mall.coupon.refund.delivery.failure", "reason", "infrastructure");
        jdbc.execute("""
                CREATE TRIGGER fixture_refund_db_failure BEFORE UPDATE ON coupon_settlement FOR EACH ROW
                BEGIN
                  IF NEW.order_id = 'w1-db-window' AND NEW.status = 3 THEN
                    SIGNAL SQLSTATE '40001' SET MESSAGE_TEXT = 'fixture rollback';
                  END IF;
                END
                """);
        try {
            listener.stop();
            var notice = send(1, hold.order(), payload, OrderRefundedMessage.class);
            LocalDateTime returned;
            LocalDateTime receipt;
            long releasedAt;
            try (var fault = new CommitWindow(notice, listener, factory)) {
                listener.start();
                await().alias("same paid refund retries its MySQL transaction four times").atMost(TIMEOUT)
                        .until(() -> counter("mall.coupon.refund.delivery.failure", "reason", "infrastructure") >= priorFailures + 4);
                assertTrue(committed(notice) <= notice.offset());
                assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(hold).getStatus());
                assertEquals(CouponEnums.COUPON_USED, wallet(hold).getStatus());
                jdbc.execute("DROP TRIGGER fixture_refund_db_failure");
                releasedAt = System.nanoTime();
                fault.stopAtAttempt();
                assertTrue(committed(notice) <= notice.offset());
                assertReturned(hold);
                returned = wallet(hold).getUpdateTime();
                receipt = row(hold).getUpdateTime();
                awaitLaterDatabaseTime(receipt, returned);
            }
            listener.start();
            awaitCommit(notice);
            assertEquals(returned, wallet(hold).getUpdateTime());
            assertEquals(receipt, row(hold).getUpdateTime());
            assertEquals(dlqStart, end(DLQ, 1));
            log.info("Refund acceptance database release through replay commit ms={}", elapsedMillis(releasedAt));
        } finally {
            jdbc.execute("DROP TRIGGER IF EXISTS fixture_refund_db_failure");
        }
    }

    void verifyExpiryAndOrdering() throws Exception {
        Hold expired = hold(94501, "w1-expired-first-refund", 81L, true, false);
        Hold current = hold(94502, "w1-unexpired", null, false, true);
        Hold rolling = hold(94503, "w1-rolling", null, false, true);
        long start = System.nanoTime();
        var expiredOffset = send(0, expired);
        var currentOffset = send(1, current);
        var rollingOffset = send(0, rolling.order(), json.writeValueAsBytes(Map.of(
                "userId", rolling.user(), "orderId", rolling.order(), "refundId", rolling.order())), OrderRefundedMessage.class);
        awaitCommit(expiredOffset);
        awaitCommit(currentOffset);
        awaitCommit(rollingOffset);
        log.info("Refund acceptance normal broker send through group commit records=3 elapsedMs={}", elapsedMillis(start));
        var paid = new OrderPaidMessage();
        paid.setOrderId(expired.order());
        paid.setUserId(expired.user());
        paid.setCouponId(expired.coupon());
        paid.setPayTime(LocalDateTime.now());
        var late = regular.send(CommonConstant.MQ_TOPIC_ORDER_PAID, expired.order(), paid).get(10, TimeUnit.SECONDS).getRecordMetadata();
        await().atMost(TIMEOUT).until(() -> committed(CommonConstant.MQ_GROUP_COUPON_ORDER_PAID, late) > late.offset());
        assertReturned(expired);
        assertReturned(current);
        assertReturned(rolling);
        assertEquals(CouponEnums.SETTLEMENT_REFUNDED, row(expired).getStatus());
    }

    void verifyBindingConflictsAndCancelledHistory() throws Exception {
        Hold missing = new Hold(94504, "w1-bound-without-settlement", null, false);
        verifyBindingConflict(missing, json.writeValueAsBytes(refund(missing)));
        assertNull(row(missing));

        Hold cancelled = hold(94505, "w1-no-coupon-cancelled", null, false, false);
        assertEquals(1, settlements.advanceToCancelled(row(cancelled).getId(), cancelled.user()));
        assertEquals(1, wallets.unlockLockedCoupon(cancelled.coupon(), cancelled.user(), cancelled.order()));
        long dlqStart = end(DLQ, 0);
        awaitCommit(send(0, cancelled.order(), noCouponBytes(cancelled), OrderRefundedMessage.class));
        assertEquals(dlqStart, end(DLQ, 0));
        assertEquals(CouponEnums.SETTLEMENT_CANCELLED, row(cancelled).getStatus());
        assertEquals(CouponEnums.COUPON_UNUSED, wallet(cancelled).getStatus());

        Hold clean = new Hold(94507, "w1-no-coupon-clean", null, false);
        Hold rolling = new Hold(94508, "w1-no-coupon-rolling", null, false);
        assertEquals(0, noCouponSettlementCount(clean, rolling));
        var cleanOffset = send(0, clean.order(), noCouponBytes(clean), OrderRefundedMessage.class);
        var rollingOffset = send(0, rolling.order(), json.writeValueAsBytes(Map.of(
                "userId", rolling.user(), "orderId", rolling.order(), "refundId", rolling.order())), OrderRefundedMessage.class);
        awaitCommit(cleanOffset);
        awaitCommit(rollingOffset);
        assertEquals(dlqStart, end(DLQ, 0));
        assertEquals(0, noCouponSettlementCount(clean, rolling));

        Hold active = hold(94506, "w1-no-coupon-active", null, false, true);
        verifyBindingConflict(active, noCouponBytes(active));
        assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(active).getStatus());
        assertEquals(active.order(), wallet(active).getOrderId());
        assertEquals(CouponEnums.COUPON_USED, wallet(active).getStatus());
    }

    private int noCouponSettlementCount(Hold first, Hold second) {
        return Objects.requireNonNull(jdbc.queryForObject(
                "SELECT COUNT(*) FROM coupon_settlement WHERE order_id IN (?, ?)", Integer.class, first.order(), second.order()));
    }

    private byte[] noCouponBytes(Hold hold) throws Exception {
        var event = refund(hold);
        event.setCouponBound(false);
        event.setCouponId(null);
        return json.writeValueAsBytes(event);
    }

    private void verifyBindingConflict(Hold hold, byte[] payload) throws Exception {
        long dlqStart = end(DLQ, 0);
        var notice = send(0, hold.order(), payload, OrderRefundedMessage.class);
        awaitCommit(notice);
        assertEquals(dlqStart + 1, end(DLQ, 0));
        assertDeadLetter(readDlq(0, dlqStart), notice, hold.order(), payload, "order_conflict");
    }

    void verifyOperations(Path directory, Map<String, Object> mysql) throws Exception {
        var cli = new RefundOpsCliFixture(json, directory, bootstrap, mysql);
        cli.initializePaymentTables(Objects.requireNonNull(jdbc.getDataSource()));
        verifyV1Convergence(cli);
        var isolated = hold(94601, "w1-ops-dlq", 81L, false, true);
        var history = hold(94602, "w1-ops-history", 82L, false, true);
        seedPaidRefund(isolated);
        seedPaidRefund(history);
        var baseline = cli.registryCommand(0, "REGISTRY_STATUS", "discover");
        assertEquals(0, baseline.path("scan_remaining_offsets").asInt(-1));
        int partition = 1;
        long physical = end(DLQ, partition);
        byte[] poison = noCouponBytes(isolated);
        var original = send(partition, isolated.order(), poison, OrderRefundedMessage.class);
        awaitCommit(original);
        var dead = readDlq(partition, physical);
        assertDeadLetter(dead, original, isolated.order(), poison, "order_conflict");
        var duplicate = new ProducerRecord<>(DLQ, partition, null, dead.key(), dead.value(), dead.headers());
        assertEquals(physical + 1, raw.send(duplicate).get(10, TimeUnit.SECONDS).offset());

        var page = cli.registryCommand(0, "REGISTRY_STATUS", "discover", "--limit", "1");
        assertEquals(1, page.path("scan_remaining_offsets").asInt(-1));
        var caughtUp = cli.registryCommand(0, "REGISTRY_STATUS", "discover", "--limit", "1");
        assertEquals(0, caughtUp.path("scan_remaining_offsets").asInt(-1));
        assertEquals(baseline.path("open_count").asInt() + 1, caughtUp.path("open_count").asInt());
        assertTrue(caughtUp.path("oldest_open_age_seconds").isIntegralNumber());
        var open = cli.registryCommand(3, "REGISTRY_STATUS", "status", "--alert", "--max-open-age-seconds", "0");
        assertEquals("OPEN", open.path("health").asText());
        var cases = cli.registryCommand(0, "REGISTRY_PAGE", "cases");
        var entry = StreamSupport.stream(cases.path("items").spliterator(), false)
                .filter(item -> item.path("source_partition").asInt(-1) == partition
                        && item.path("source_offset").asLong(-1) == original.offset())
                .findFirst().orElseThrow();
        assertEquals(2, entry.path("copies").asInt());
        assertEquals(physical, entry.path("first_dlq_offset").asLong(-1));
        assertEquals(end(SOURCE, partition), committed(original));
        assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(isolated).getStatus());

        var archive = directory.resolve("isolated.json");
        cli.stage(0, "DLQ_RECORD", "inspect", Integer.toString(partition), Long.toString(physical), "--archive", archive.toString());
        var dlqLookup = List.of("dlq", Integer.toString(partition), Long.toString(physical),
                Long.toString(isolated.user()), isolated.order());
        var sourceEnd = refundEnds();
        cli.stage(2, "REJECTED", "dlq", Integer.toString(partition), Long.toString(physical),
                Long.toString(history.user()), history.order(), "--execute", history.order());
        assertEquals(sourceEnd, refundEnds());
        verifyOpsReplay(cli, isolated, partition, dlqLookup);

        var close = cli.registryCommand(0, "CASE_CLOSED", "close", Integer.toString(partition), Long.toString(original.offset()),
                Long.toString(isolated.user()), isolated.order(), "--archive", archive.toString(),
                "--operator", "fixture-a5", "--audit-ref", "fixture-dlq-case");
        assertEquals(entry.path("id"), close.path("case_id"));
        assertEquals("ALREADY_REFUNDED", close.path("outcome").asText());
        var closed = cli.registryCommand(0, "REGISTRY_STATUS", "discover");
        assertEquals(baseline.path("open_count"), closed.path("open_count"));
        assertEquals(baseline.path("closed_count").asInt() + 1, closed.path("closed_count").asInt());

        int historyPartition = Utils.toPositive(Utils.murmur2(bytes(history.order()))) % refundEnds().size();
        var skipped = skipFixtureNotice(history, historyPartition);
        assertEquals(skipped.offset() + 1, committed(skipped));
        assertEquals(CouponEnums.SETTLEMENT_SETTLED, row(history).getStatus());
        sourceEnd = refundEnds();
        cli.stage(2, "REJECTED", "ledger", Long.toString(isolated.user()), history.order(), "--execute", history.order());
        assertEquals(sourceEnd, refundEnds());
        verifyOpsReplay(cli, history, historyPartition, List.of("ledger", Long.toString(history.user()), history.order()));
    }

    private void verifyV1Convergence(RefundOpsCliFixture cli) throws Exception {
        var v1 = new Hold(94603, "w1-ops-v1", null, false);
        var refundedV1 = new Hold(94604, "w1-ops-v1-refunded", null, false);
        insertWallet(v1, CouponEnums.COUPON_USED);
        seedPaidRefund(v1, null);
        insertWallet(refundedV1, CouponEnums.COUPON_UNUSED);
        seedPaidRefund(refundedV1);
        jdbc.update("UPDATE seckill_order SET merchant_id = ? WHERE order_id = ?", 73L, refundedV1.order());
        var dryRun = cli.stage(3, "V1_CONVERGENCE_SUMMARY", "converge-v1", "--check-clean");
        assertEquals(2, dryRun.path("backfillable_count").asInt(-1));
        assertEquals(0, dryRun.path("backfilled_count").asInt(-1));
        assertFalse(dryRun.path("ready_for_v2_cutover").asBoolean());
        assertNull(row(v1));
        assertNull(row(refundedV1));
        assertNull(jdbc.queryForObject("SELECT coupon_id FROM seckill_order WHERE order_id = ?", Long.class, v1.order()));

        var execution = cli.stage(0, "V1_CONVERGENCE_SUMMARY", "converge-v1", "--execute",
                "--operator", "fixture-a5", "--audit-ref", "fixture-convergence");
        assertEquals(2, execution.path("backfilled_count").asInt(-1));
        assertTrue(execution.path("ready_for_v2_cutover").asBoolean());
        var settled = row(v1);
        assertEquals(CouponEnums.SETTLEMENT_SETTLED, settled.getStatus());
        assertEquals(v1.coupon(), jdbc.queryForObject("SELECT coupon_id FROM seckill_order WHERE order_id = ?", Long.class, v1.order()));
        assertNull(settled.getIssuerMerchantId());
        assertEquals(0, BigDecimal.valueOf(9).compareTo(settled.getPayAmount()));
        var refunded = row(refundedV1);
        assertEquals(CouponEnums.SETTLEMENT_REFUNDED, refunded.getStatus());
        assertEquals(refundedV1.order(), refunded.getRefundId());
        assertNull(refunded.getIssuerMerchantId());
        assertEquals(73L, refunded.getOrderMerchantId());
        assertEquals(CouponEnums.COUPON_UNUSED, wallet(refundedV1).getStatus());
        assertNull(wallet(refundedV1).getOrderId());
        var clean = cli.stage(0, "V1_CONVERGENCE_SUMMARY", "converge-v1", "--check-clean");
        assertTrue(clean.path("ready_for_v2_cutover").asBoolean());

        var repeated = cli.stage(0, "V1_CONVERGENCE_SUMMARY", "converge-v1", "--execute",
                "--operator", "fixture-a5", "--audit-ref", "fixture-convergence");
        assertEquals(0, repeated.path("backfilled_count").asInt(-1));
        assertEquals(settled.getId(), row(v1).getId());
        assertEquals(refunded.getId(), row(refundedV1).getId());
        awaitCommit(send(0, v1));
        assertReturned(v1);
    }

    void verifyWalletCacheInterleavings(UserCouponCacheService cache) throws Exception {
        Hold paid = hold(94701, "w1-cache-paid", 81L, false, false);
        verifyDelayedEviction(cache, paid, () -> settlementService.settleByOrder(paid.order(), paid.user(), paid.coupon()));
        Hold lock = new Hold(94702, "w1-cache-lock", 81L, false);
        insertWallet(lock, CouponEnums.COUPON_UNUSED);
        verifyDelayedEviction(cache, lock, () -> lockWallet(lock, lock.order()));
    }

    private void verifyDelayedEviction(UserCouponCacheService cache, Hold hold, Runnable commit) throws Exception {
        var delayed = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        doAnswer(invocation -> {
            delayed.countDown();
            assertTrue(resume.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
            return invocation.callRealMethod();
        }).when(cache).evictUnusedCoupons(hold.user());
        var executor = Executors.newSingleThreadExecutor();
        try {
            var committed = executor.submit(commit);
            assertTrue(delayed.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
            assertEquals(hold.order(), wallet(hold).getOrderId());
            awaitCommit(send(0, hold));
            assertReturned(hold);
            assertTrue(walletVisible(hold));
            assertNotNull(redis.opsForZSet().score(RedisKey.userUnusedCouponZSet(hold.user()), Long.toString(hold.coupon())));
            resume.countDown();
            committed.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            assertTrue(walletVisible(hold));
            String nextOrder = hold.order() + "-reuse";
            lockWallet(hold, nextOrder);
            awaitCommit(send(0, hold));
            assertEquals(nextOrder, wallet(hold).getOrderId());
            assertEquals(CouponEnums.COUPON_LOCKED, wallet(hold).getStatus());
            assertFalse(walletVisible(hold));
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    void verifySettlementCacheRecovery(UserCouponCacheService cache) throws Exception {
        Hold hold = hold(94703, "w1-cache-settlement", null, false, true);
        assertFalse(walletVisible(hold));
        assertNotNull(redis.opsForZSet().score(RedisKey.userUnusedCouponZSet(hold.user()), "-1"));
        var recovered = new AtomicBoolean();
        doAnswer(invocation -> {
            if (!recovered.get()) {
                throw new RedisConnectionFailureException("fixture wallet index invalidation failed");
            }
            return invocation.callRealMethod();
        }).when(cache).evictRefundWallet(hold.user());
        double priorFailures = counter("mall.coupon.refund.delivery.failure", "reason", "infrastructure");
        var notice = send(1, hold);
        try {
            await().atMost(TIMEOUT).until(() -> counter("mall.coupon.refund.delivery.failure", "reason", "infrastructure") > priorFailures);
            assertTrue(committed(notice) <= notice.offset());
            assertReturned(hold);
            assertFalse(walletVisible(hold));
            var returned = wallet(hold).getUpdateTime();
            var receipt = row(hold).getUpdateTime();
            awaitLaterDatabaseTime(receipt, returned);
            recovered.set(true);
            awaitCommit(notice);
            assertTrue(walletVisible(hold));
            assertEquals(receipt, row(hold).getUpdateTime());
            assertEquals(returned, wallet(hold).getUpdateTime());
        } finally {
            recovered.set(true);
        }
    }

    private void lockWallet(Hold hold, String orderId) {
        var request = new CouponLockRequest();
        request.setUserId(hold.user());
        request.setOrderId(orderId);
        request.setUserCouponId(hold.coupon());
        request.setMerchantId(hold.issuer());
        request.setOrderAmount(BigDecimal.TEN);
        settlementService.lockCoupon(request);
    }

    private boolean walletVisible(Hold hold) {
        UserContext.set(hold.user(), CommonConstant.ROLE_USER);
        try {
            return couponService.listMyCoupons(CouponEnums.COUPON_UNUSED).stream()
                    .anyMatch(item -> item.getId() == hold.coupon());
        } finally {
            UserContext.clear();
        }
    }

    private void seedPaidRefund(Hold hold) {
        seedPaidRefund(hold, hold.coupon());
    }

    private void seedPaidRefund(Hold hold, Long couponId) {
        LocalDateTime paid = LocalDateTime.of(2026, 11, 30, 10, 0);
        LocalDateTime refunded = paid.plusMinutes(30);
        jdbc.update("""
                INSERT INTO seckill_order
                    (order_id, user_id, merchant_id, seckill_price, quantity, total_amount, coupon_id,
                     discount_amount, pay_amount, status, create_time, pay_time)
                VALUES (?, ?, ?, 10, 1, 10, ?, 1, 9, 1, ?, ?)
                """, hold.order(), hold.user(), hold.issuer(), couponId, paid, paid);
        jdbc.update("""
                INSERT INTO local_channel_charge (user_id, order_id, captured_amount, captured_at, refunded_at)
                VALUES (?, ?, 9, ?, ?)
                """, hold.user(), hold.order(), paid, refunded);
        jdbc.update("""
                INSERT INTO order_payment_ledger
                    (user_id, order_id, captured_amount, paid_at, refunded_amount, refunded_at, state, reason)
                VALUES (?, ?, 9, ?, 9, ?, 'REFUNDED', 'REQUESTED')
                """, hold.user(), hold.order(), paid, refunded);
    }

    private RecordMetadata skipFixtureNotice(Hold history, int partition) throws Exception {
        listener.stop();
        try {
            await().atMost(TIMEOUT).until(() -> admin.describeConsumerGroups(List.of(GROUP)).describedGroups()
                    .get(GROUP).get(5, TimeUnit.SECONDS).members().isEmpty());
            var skipped = send(partition, history);
            admin.alterConsumerGroupOffsets(GROUP, Map.of(new TopicPartition(SOURCE, partition), new OffsetAndMetadata(skipped.offset() + 1)))
                    .all().get(10, TimeUnit.SECONDS);
            return skipped;
        } finally {
            listener.start();
        }
    }

    private void verifyOpsReplay(RefundOpsCliFixture cli, Hold hold, int partition, List<String> lookup) throws Exception {
        var preview = cli.stage(0, "PREVIEW", lookup.toArray(String[]::new));
        assertOpsSnapshot(preview, hold, "PENDING", CouponEnums.SETTLEMENT_SETTLED, CouponEnums.COUPON_USED);
        var execute = new java.util.ArrayList<>(lookup);
        execute.addAll(List.of("--execute", hold.order()));
        var command = execute.toArray(String[]::new);
        var sourceEnd = refundEnds();
        long started = System.nanoTime();
        var ack = cli.stage(0, "BROKER_ACK", command).path("target");
        assertEquals(SOURCE, ack.path("topic").asText());
        assertEquals(partition, ack.path("partition").asInt(-1));
        long replayOffset = ack.path("offset").asLong(-1);
        assertEquals(sourceEnd.get(partition).longValue(), replayOffset);
        var replay = readAt(SOURCE, partition, replayOffset);
        assertArrayEquals(bytes(hold.order()), replay.key());
        var notification = json.readTree(replay.value());
        assertEquals(hold.user(), notification.path("userId").asLong(-1));
        assertEquals(hold.order(), notification.path("orderId").asText());
        assertEquals(hold.order(), notification.path("refundId").asText());
        assertTrue(notification.path("couponBound").isBoolean());
        assertTrue(notification.path("couponBound").booleanValue());
        assertTrue(notification.path("couponId").isIntegralNumber());
        assertEquals(hold.coupon(), notification.path("couponId").longValue());
        await().atMost(TIMEOUT).until(() -> committed(GROUP, SOURCE, partition) > replayOffset);
        long duration = elapsedMillis(started);
        assertReturned(hold);
        var finalPreview = cli.stage(0, "PREVIEW", lookup.toArray(String[]::new));
        assertOpsSnapshot(finalPreview, hold, "ALREADY_REFUNDED", CouponEnums.SETTLEMENT_REFUNDED, CouponEnums.COUPON_UNUSED);
        var returned = wallet(hold).getUpdateTime();
        var receipt = row(hold).getUpdateTime();
        awaitLaterDatabaseTime(receipt, returned);
        sourceEnd = refundEnds();
        var repeated = cli.stage(0, "ALREADY_TERMINAL", command);
        assertEquals("ALREADY_REFUNDED", repeated.path("outcome").asText());
        assertEquals(sourceEnd, refundEnds());
        assertEquals(returned, wallet(hold).getUpdateTime());
        assertEquals(receipt, row(hold).getUpdateTime());
        log.info("Refund A5 committed order={} partition={} replayOffset={} groupOffset={} elapsedMs={}",
                hold.order(), partition, replayOffset, committed(GROUP, SOURCE, partition), duration);
    }

    private void assertOpsSnapshot(JsonNode preview, Hold hold, String outcome, int settlementStatus, int couponStatus) {
        assertEquals(outcome, preview.path("outcome").asText());
        assertEquals(hold.order(), preview.path("refund_id").asText());
        var payment = preview.path("order");
        assertEquals(hold.user(), payment.path("user_id").asLong(-1));
        assertEquals(hold.coupon(), payment.path("coupon_id").asLong(-1));
        assertEquals(hold.issuer().longValue(), payment.path("merchant_id").asLong(-1));
        assertEquals("REFUNDED", payment.path("state").asText());
        assertEquals(1, payment.path("order_status").asInt(-1));
        assertEquals(payment.path("refunded_at"), payment.path("channel_refunded_at"));
        assertEquals(payment.path("paid_at"), payment.path("pay_time"));
        assertEquals(payment.path("captured_amount"), payment.path("refunded_amount"));
        assertEquals(payment.path("captured_amount"), payment.path("channel_amount"));
        assertEquals(0, BigDecimal.valueOf(9).compareTo(new BigDecimal(payment.path("captured_amount").asText())));
        var settlement = preview.path("settlements").get(0);
        var wallet = preview.path("wallets").get(0);
        assertEquals(hold.issuer().longValue(), settlement.path("issuer_merchant_id").asLong(-1));
        assertEquals(hold.issuer().longValue(), wallet.path("merchant_id").asLong(-1));
        assertEquals(settlementStatus, settlement.path("status").asInt(-1));
        assertEquals(couponStatus, wallet.path("status").asInt(-1));
    }

    private Map<Integer, Long> refundEnds() throws Exception {
        return Map.of(0, end(SOURCE, 0), 1, end(SOURCE, 1));
    }

    private void changeDlqLimit(String value, ConfigEntry.ConfigSource source) throws Exception {
        boolean override = source == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG;
        var entry = new ConfigEntry(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, override ? value : null);
        var update = new AlterConfigOp(entry, override ? AlterConfigOp.OpType.SET : AlterConfigOp.OpType.DELETE);
        var topic = new ConfigResource(ConfigResource.Type.TOPIC, DLQ);
        admin.incrementalAlterConfigs(Map.of(topic, List.of(update))).all().get(10, TimeUnit.SECONDS);
        await().alias("effective DLQ max.message.bytes=" + value + " from " + source).atMost(TIMEOUT).until(() -> {
            var observed = topicMessageLimit(DLQ);
            return observed.value().equals(value) && observed.source() == source;
        });
    }

    private ConfigEntry topicMessageLimit(String name) throws Exception {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        var config = admin.describeConfigs(List.of(resource)).values().get(resource).get(5, TimeUnit.SECONDS);
        return config.get(TopicConfig.MAX_MESSAGE_BYTES_CONFIG);
    }

    private double invalidJsonDlqWriteFailures() {
        return meters.find("mall.coupon.refund.dlq").tags("result", "failed", "reason", "invalid_json")
                .counters().stream().mapToDouble(Counter::count).sum();
    }

    private double counter(String name, String tag, String value) {
        return meters.find(name).tag(tag, value).counters().stream().mapToDouble(Counter::count).sum();
    }

    private void awaitLaterDatabaseTime(LocalDateTime settlement, LocalDateTime wallet) {
        var later = settlement.isAfter(wallet) ? settlement : wallet;
        await().atMost(TIMEOUT).until(() -> {
            var now = jdbc.queryForObject("SELECT NOW()", LocalDateTime.class);
            return now != null && now.isAfter(later);
        });
    }

    private Hold hold(long user, String order, Long issuer, boolean expired, boolean paid) {
        var hold = new Hold(user, order, issuer, expired);
        insertWallet(hold, paid ? CouponEnums.COUPON_USED : CouponEnums.COUPON_LOCKED);
        LocalDateTime now = LocalDateTime.now();
        var row = new CouponSettlement();
        row.setId(hold.coupon());
        row.setUserId(user);
        row.setOrderId(order);
        row.setUserCouponId(hold.coupon());
        row.setIssuerMerchantId(issuer);
        row.setOrderMerchantId(issuer);
        row.setTemplateId(REFUND_FIXTURE_TEMPLATE);
        row.setStatus(paid ? CouponEnums.SETTLEMENT_SETTLED : CouponEnums.SETTLEMENT_LOCKED);
        row.setOrderAmount(BigDecimal.TEN);
        row.setDiscountAmount(BigDecimal.ONE);
        row.setPayAmount(BigDecimal.valueOf(9));
        row.setLockTime(now.minusMinutes(1));
        row.setSettleTime(paid ? now : null);
        row.setCreateTime(now);
        row.setUpdateTime(now.minusSeconds(10));
        assertEquals(1, settlements.insert(row));
        return hold;
    }

    private void insertWallet(Hold hold, int status) {
        LocalDateTime now = LocalDateTime.now();
        var wallet = new UserCoupon();
        wallet.setId(hold.coupon());
        wallet.setUserId(hold.user());
        wallet.setTemplateId(REFUND_FIXTURE_TEMPLATE);
        wallet.setMerchantId(hold.issuer());
        wallet.setCouponName("Refund fixture");
        wallet.setType(CouponEnums.TYPE_FIXED);
        wallet.setDiscountValue(BigDecimal.ONE);
        wallet.setThreshold(BigDecimal.ZERO);
        wallet.setStatus(status);
        wallet.setOrderId(status == CouponEnums.COUPON_UNUSED ? null : hold.order());
        wallet.setExpireTime(hold.expired() ? now.minusDays(1) : now.plusDays(1));
        wallet.setUseTime(status == CouponEnums.COUPON_USED ? now : null);
        wallet.setCreateTime(now.minusDays(2));
        wallet.setUpdateTime(now.minusSeconds(10));
        assertEquals(1, wallets.insert(wallet));
    }

    private CouponSettlement row(Hold hold) {
        return settlements.selectByOrderAndCoupon(hold.user(), hold.order(), hold.coupon());
    }

    private UserCoupon wallet(Hold hold) {
        return wallets.selectByIdAndUser(hold.coupon(), hold.user());
    }

    private void assertReturned(Hold hold) {
        var row = row(hold);
        assertEquals(CouponEnums.SETTLEMENT_REFUNDED, row.getStatus());
        assertEquals(hold.order(), row.getRefundId());
        assertEquals(hold.issuer(), row.getIssuerMerchantId());
        assertEquals(hold.issuer(), row.getOrderMerchantId());
        assertEquals(REFUND_FIXTURE_TEMPLATE, row.getTemplateId());
        var wallet = wallet(hold);
        assertEquals(hold.expired() ? CouponEnums.COUPON_EXPIRED : CouponEnums.COUPON_UNUSED, wallet.getStatus());
        assertEquals(hold.issuer(), wallet.getMerchantId());
        assertEquals(REFUND_FIXTURE_TEMPLATE, wallet.getTemplateId());
        assertNull(wallet.getOrderId());
        assertNull(wallet.getUseTime());
    }

    private RecordMetadata send(int partition, Hold hold) throws Exception {
        return send(partition, hold.order(), json.writeValueAsBytes(refund(hold)), OrderRefundedMessage.class);
    }

    private RecordMetadata send(int partition, String key, byte[] value, Class<?> type) throws Exception {
        var record = new ProducerRecord<>(SOURCE, partition, bytes(key), value);
        record.headers().add(AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, bytes(type.getName()));
        return raw.send(record).get(10, TimeUnit.SECONDS);
    }

    private static OrderRefundedMessage refund(Hold hold) {
        var notice = new OrderRefundedMessage();
        notice.setUserId(hold.user());
        notice.setOrderId(hold.order());
        notice.setRefundId(hold.order());
        notice.setCouponBound(true);
        notice.setCouponId(hold.coupon());
        return notice;
    }

    private void awaitCommit(RecordMetadata record) {
        await().alias("refund group commit beyond " + record.topic() + "/" + record.partition() + "@" + record.offset())
                .atMost(TIMEOUT).until(() -> committed(record) > record.offset());
    }

    private long committed(RecordMetadata record) throws Exception {
        return committed(GROUP, record);
    }

    private long committed(String group, RecordMetadata record) throws Exception {
        return committed(group, record.topic(), record.partition());
    }

    private long committed(String group, String topic, int partition) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var committed = offsets.get(new TopicPartition(topic, partition));
        return committed == null ? -1 : committed.offset();
    }

    private long end(String topic, int partition) throws Exception {
        var location = new TopicPartition(topic, partition);
        return admin.listOffsets(Map.of(location, OffsetSpec.latest())).partitionResult(location).get(5, TimeUnit.SECONDS).offset();
    }

    private ConsumerRecord<byte[], byte[]> readDlq(int partition, long offset) {
        return readAt(DLQ, partition, offset);
    }

    private ConsumerRecord<byte[], byte[]> readAt(String topic, int partition, long offset) {
        var location = new TopicPartition(topic, partition);
        try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false),
                new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(location));
            consumer.seek(location, offset);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                var records = consumer.poll(Duration.ofMillis(250)).records(location);
                if (!records.isEmpty()) {
                    var record = records.get(0);
                    assertEquals(offset, record.offset());
                    return record;
                }
            }
            throw new AssertionError("No record at " + location + "@" + offset);
        }
    }

    private static void assertDeadLetter(ConsumerRecord<byte[], byte[]> dead, RecordMetadata source,
                                         String key, byte[] value, String reason) {
        assertEquals(source.partition(), dead.partition());
        assertArrayEquals(bytes(key), dead.key());
        assertArrayEquals(value, dead.value());
        assertArrayEquals(bytes(SOURCE), header(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC));
        assertArrayEquals(bytes(GROUP), header(dead, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP));
        assertArrayEquals(bytes(reason), header(dead, KafkaHeaders.DLT_EXCEPTION_MESSAGE));
        assertEquals(source.partition(), ByteBuffer.wrap(header(dead, KafkaHeaders.DLT_ORIGINAL_PARTITION)).getInt());
        assertEquals(source.offset(), ByteBuffer.wrap(header(dead, KafkaHeaders.DLT_ORIGINAL_OFFSET)).getLong());
    }

    private static byte[] header(ConsumerRecord<byte[], byte[]> record, String name) {
        var header = record.headers().lastHeader(name);
        assertNotNull(header);
        return header.value();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static long elapsedMillis(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    @Override
    public void close() {
        if (!listener.isRunning()) {
            listener.start();
        }
        raw.close(Duration.ofSeconds(3));
        admin.close(Duration.ofSeconds(3));
    }

    private record Hold(long user, String order, Long issuer, boolean expired) {
        long coupon() {
            return user + 100_000L;
        }
    }

    static final class CommitWindow implements ConsumerPostProcessor<Object, Object>, AutoCloseable {
        private final TopicPartition partition;
        private final long sourceOffset;
        private final MessageListenerContainer listener;
        private final ConcurrentKafkaListenerContainerFactory<Object, Object> factory;
        private final boolean previousStopImmediate;
        private final CountDownLatch attempted = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean armed = new AtomicBoolean(true);

        CommitWindow(RecordMetadata record, MessageListenerContainer listener,
                     ConcurrentKafkaListenerContainerFactory<Object, Object> factory) {
            partition = new TopicPartition(record.topic(), record.partition());
            sourceOffset = record.offset();
            this.listener = listener;
            this.factory = factory;
            var properties = listener.getContainerProperties();
            previousStopImmediate = properties.isStopImmediate();
            properties.setStopImmediate(true);
            factory.getConsumerFactory().addPostProcessor(this);
        }

        void stopAtAttempt() throws InterruptedException {
            assertTrue(attempted.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
            var stopped = new CountDownLatch(1);
            listener.stop(stopped::countDown);
            release.countDown();
            assertTrue(stopped.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
        }

        @Override
        public void close() {
            release.countDown();
            try {
                if (listener.isRunning()) {
                    listener.stop();
                }
            } finally {
                armed.set(false);
                factory.getConsumerFactory().removePostProcessor(this);
                listener.getContainerProperties().setStopImmediate(previousStopImmediate);
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public Consumer<Object, Object> apply(Consumer<Object, Object> delegate) {
            return (Consumer<Object, Object>) Proxy.newProxyInstance(Consumer.class.getClassLoader(), new Class<?>[]{Consumer.class},
                    (proxy, method, args) -> {
                        if (armed.get() && "commitSync".equals(method.getName()) && args != null && args[0] instanceof Map<?, ?> offsets
                                && offsets.get(partition) instanceof OffsetAndMetadata change && change.offset() > sourceOffset) {
                            attempted.countDown();
                            assertTrue(release.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
                            throw new CommitFailedException();
                        }
                        try {
                            return method.invoke(delegate, args);
                        } catch (InvocationTargetException error) {
                            throw error.getCause();
                        }
                    });
        }
    }
}
