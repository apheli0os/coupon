package com.mall.order;

import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.OrderListItem;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.job.OrderEventRelay;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.common.seckill.ReleaseReason;
import com.mall.order.service.OrderListService;
import com.mall.order.service.KafkaDurableOrderService;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPaymentTransactions.PostingAction;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.service.OrderSnapshotWriter;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import com.mysql.cj.jdbc.MysqlDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = OrderServiceApplication.class)
@org.springframework.context.annotation.Import(MerchantPostingTrace.class)
@Tag("container-integration")
class OrderServiceIntegrationIT {

    private static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("mall_order")
                    .withTmpFs(Map.of("/var/lib/mysql", "rw,nosuid,size=512m,mode=1777"))
                    .withCommand(
                            "--character-set-server=utf8mb4",
                            "--collation-server=utf8mb4_unicode_ci",
                            "--default-time-zone=+08:00",
                            "--skip-log-bin",
                            "--innodb-flush-log-at-trx-commit=0",
                            "--innodb-doublewrite=0",
                            "--innodb-buffer-pool-size=128M");

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
                    .withExposedPorts(6379)
                    .withCommand("redis-server", "--save", "", "--appendonly", "no");

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.2"))
                    .withTmpFs(Map.of("/tmp/kraft-combined-logs", "rw,nosuid,size=128m,mode=1777"))
                    .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m");

    static {
        MYSQL.start();
        REDIS.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        String jwtKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.jwt.secret", () -> jwtKey);
        String internalKey = java.util.UUID.randomUUID().toString();
        registry.add("mall.internal.key", () -> internalKey);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("mall.local-payments.retry-ms", () -> "3600000");
        registry.add("mall.order.payment.combined-read", () -> "true");
        registry.add("mall.order.payment.combined-capture", () -> "true");
        registry.add("mall.order.payment.guarded-capture-percent", () -> "100");
        registry.add("mall.order.payment.async-posting", () -> "true");
        registry.add("mall.order.payment.merchant-merge-poll", () -> "true");
        registry.add("mall.order.payment.await-posting", () -> "true");
        registry.add("mall.order.payment.merchant-batch-size", () -> "8");
        registry.add("mall.order.payment.merchant-workers", () -> "1");
        registry.add("mall.order.kafka-durable.batch-redis", () -> "true");
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.task.scheduling.enabled", () -> "false");
        registry.add("mall.order.reservation-scan-initial-ms", () -> "3600000");
        registry.add("mall.kafka.topic.partitions", () -> "1");
        registry.add("spring.kafka.listener.concurrency", () -> System.getProperty("spring.kafka.listener.concurrency", "1"));
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private OrderService orderService;

    @Autowired
    private TransactionTemplate transactions;

    @org.springframework.boot.test.mock.mockito.MockBean
    private com.mall.order.feign.AdmissionFeignClient admissions;

    @Autowired
    private SeckillOrderMapper orderMapper;

    @Autowired
    private KafkaDurableRecordMapper durableReceipts;

    @Autowired
    private ReleasedReservationMapper receipts;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private SeckillReservationStore reservations;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private OrderSnapshotWriter snapshotWriter;

    @Autowired
    private LocalPayments localPayments;

    @Autowired
    private LocalPaymentTransactions channel;

    @Autowired
    private LocalPaymentMapper paymentMapper;

    @Autowired
    private KafkaTemplate<String, Object> kafka;

    @Test
    void receiptSnapshotPrefersTheOriginalEvenAfterReleaseAndUsesOnlyTheNewestQuarantine() {
        transactions.executeWithoutResult(tx -> {
            tx.setRollbackOnly();
            long activity = 770055L;
            long user = 770099L;
            String request = "Snapshot-a";
            String signature = "a".repeat(64);
            assertNull(durableReceipts.findReceiptByRequest(activity, user, request));
            durableReceipts.insertQuarantine("older", activity, user, request, 1L, 1, 1, 1L, 0,
                    signature, 7, 90L, "OLDER");
            durableReceipts.insertQuarantine("newer", activity, user, request, 2L, 2, 2, 2L, 1,
                    signature, 7, 80L, "NEWER");
            assertEquals(new KafkaDurableReceiptView("newer", "QUARANTINED", 2L, 2, 2, 7, 80L, "NEWER"),
                    durableReceipts.findReceiptByRequest(activity, user, request));
            assertNull(durableReceipts.findReceiptByRequest(activity + 1, user, request));
            assertNull(durableReceipts.findReceiptByRequest(activity, user + 1, request));
            assertNull(durableReceipts.findReceiptByRequest(activity, user, "snapshot-a"));
            durableReceipts.insert("original", activity, user, request, 3L, 3, 3, 3L, 2,
                    signature, "CREATED", 0, 0L, null);
            assertEquals(new KafkaDurableReceiptView("original", "CREATED", 3L, 3, 3, 0, 0L, null),
                    durableReceipts.findReceiptByRequest(activity, user, request));
            assertNull(durableReceipts.findReceiptByRequest(activity + 1, user, request));
            assertNull(durableReceipts.findReceiptByRequest(activity, user + 1, request));
            assertNull(durableReceipts.findReceiptByRequest(activity, user, "snapshot-a"));
            assertEquals(1, durableReceipts.markReleased("original", user));
            assertEquals(new KafkaDurableReceiptView("original", "RELEASED", 3L, 3, 3, 0, 0L, null),
                    durableReceipts.findReceiptByRequest(activity, user, request));
            durableReceipts.insert("isolated", activity, user, "isolated", 4L, 4, 4, 4L, 3,
                    signature, "QUARANTINED", null, null, "IDENTITY_CONFLICT");
            assertEquals(new KafkaDurableReceiptView("isolated", "QUARANTINED", 4L, 4, 4, null, null, "IDENTITY_CONFLICT"),
                    durableReceipts.findReceiptByRequest(activity, user, "isolated"));
        });
    }

    @Test
    void lastOrderFailureRollsBackAllExtendedAllocationsBeforeRedisConfirmation(
            @Autowired KafkaDurableOrderService durable,
            @Autowired KafkaDurableReservationStore store,
            @Autowired InternalServiceKey secret) {
        long activity = 92231L;
        var ttl = Duration.ofMinutes(5);
        var run = store.currentServerRunId();
        store.publish(activity, 32, 1L, ttl, true, run);
        var rows = new ArrayList<ConsumerRecord<String, SeckillOrderMessage>>();
        for (int i = 1; i <= 32; i++) {
            long user = 960000L + i;
            var message = msg("extended-" + i, activity, user);
            message.setMerchantId(71L);
            message.setRequestKey("request-" + i);
            message.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
            var hold = store.reserve(message, message.getRequestKey(), ttl, run, 0L);
            assertEquals(KafkaDurableReservationStore.ReserveOutcome.RESERVED, hold.outcome());
            message.setAdmissionEpoch(hold.epoch());
            message.setAllocationSlot(hold.slot());
            message.setAllocationVersion(hold.version());
            message.setAllocationSeq(hold.seq());
            message.setStockBucket(hold.bucket());
            message.setAllocationSignature(KafkaDurableCredential.sign(secret.value(), activity, hold.epoch(),
                    hold.slot(), hold.version(), message.getOrderId(), user, message.getRequestKey()));
            store.updateSignedPayload(activity, message.getOrderId(), message);
            rows.add(new ConsumerRecord<>(CommonConstant.MQ_TOPIC_KAFKA_DURABLE_ORDER, 0, 91000L + i, "92231", message));
        }
        String orders = "SELECT COUNT(*) FROM seckill_order WHERE activity_id=?";
        String allocations = "SELECT COUNT(*) FROM seckill_kafka_durable_record WHERE activity_id=?";
        String due = RedisKey.seckillKafkaDurableDue(activity);
        jdbcTemplate.execute("""
                CREATE TRIGGER reject_last_extended_order BEFORE INSERT ON seckill_order
                FOR EACH ROW SET NEW.user_id=IF(NEW.order_id='extended-32',NULL,NEW.user_id)
                """);
        try {
            assertThrows(DataIntegrityViolationException.class, () -> durable.tryCreateBatch(rows));
            assertEquals(0, jdbcTemplate.queryForObject(orders, Integer.class, activity));
            assertEquals(0, jdbcTemplate.queryForObject(allocations, Integer.class, activity));
            assertEquals(32L, redisTemplate.opsForZSet().size(due));
        } finally {
            jdbcTemplate.execute("DROP TRIGGER reject_last_extended_order");
        }
        try {
            assertTrue(durable.tryCreateBatch(rows));
            assertFalse(durable.tryCreateBatch(rows));
            assertEquals(32, jdbcTemplate.queryForObject(orders, Integer.class, activity));
            assertEquals(32, jdbcTemplate.queryForObject(allocations, Integer.class, activity));
            assertEquals(0L, redisTemplate.opsForZSet().size(due));
            assertEquals(91032L, durableReceipts.findByOrderId("extended-32").kafkaOffset());
        } finally {
            jdbcTemplate.update("DELETE FROM seckill_order WHERE activity_id=?", activity);
            jdbcTemplate.update("DELETE FROM seckill_kafka_durable_record WHERE activity_id=?", activity);
        }
    }

    @Test
    void compatibilityReadersResumeCommittedOffsetsAndProcessBacklogsAfterReassignment(
            @Autowired KafkaListenerEndpointRegistry registry) throws Exception {
        boolean singleCompatibilityWorker = "1".equals(System.getProperty("mall.order.kafka.compatibility-workers"));
        try (var admin = org.apache.kafka.clients.admin.Admin.create(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            for (boolean durable : List.of(false, true)) {
                String topic = durable ? CommonConstant.MQ_TOPIC_DURABLE_ORDER : CommonConstant.MQ_TOPIC_SECKILL;
                var listener = registry.getListenerContainers().stream()
                        .filter(item -> item.getContainerProperties().getTopics() != null)
                        .filter(item -> java.util.Arrays.asList(item.getContainerProperties().getTopics()).contains(topic))
                        .findFirst().orElseThrow();
                var props = listener.getContainerProperties().getKafkaConsumerProperties();
                String prefix = durable ? "mall.order.kafka.durable-fetch-" : "mall.order.kafka.fetch-";
                assertEquals(System.getProperty(prefix + "min-bytes", durable ? "16384" : "32768"),
                        props.getProperty("fetch.min.bytes"));
                assertEquals(System.getProperty(prefix + "max-wait-ms", "20"), props.getProperty("fetch.max.wait.ms"));
                String group = listener.getGroupId();
                assertNotNull(group);
                var shard = new org.apache.kafka.common.TopicPartition(topic, 0);
                long activity = durable ? 92241L : 92240L;
                var first = compatibilityOrder(durable, activity, 801L);
                var second = compatibilityOrder(durable, activity, 802L);
                var live = compatibilityOrder(durable, activity, 803L);
                try {
                    await().atMost(Duration.ofSeconds(30)).until(() -> listener.getAssignedPartitions() != null
                            && listener.getAssignedPartitions().contains(shard));
                    if (singleCompatibilityWorker) {
                        assertSingleReader(admin, listener, group);
                    }
                    long initial = publishCompatibilityOrder(topic, first);
                    awaitCompatibilityCommit(admin, group, shard, initial, first);
                    listener.stop();
                    await().atMost(Duration.ofSeconds(30)).until(() -> admin.describeConsumerGroups(List.of(group))
                            .all().get(5, TimeUnit.SECONDS).get(group).members().isEmpty());
                    publishCompatibilityOrder(topic, first);
                    long queued = publishCompatibilityOrder(topic, second);
                    assertNull(orderMapper.findOwned(second.getOrderId(), second.getUserId()));
                    assertEquals(initial, admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS).get(shard).offset());
                    listener.start();
                    awaitCompatibilityCommit(admin, group, shard, queued, second);
                    if (singleCompatibilityWorker) {
                        assertSingleReader(admin, listener, group);
                    }
                    long latest = publishCompatibilityOrder(topic, live);
                    awaitCompatibilityCommit(admin, group, shard, latest, live);
                    assertEquals(3, jdbcTemplate.queryForObject(
                            "SELECT COUNT(*) FROM seckill_order WHERE activity_id=?", Integer.class, activity));
                    assertNotNull(orderMapper.findOwned(first.getOrderId(), first.getUserId()));
                } finally {
                    if (!listener.isRunning()) {
                        listener.start();
                    }
                    jdbcTemplate.update("DELETE FROM seckill_order WHERE activity_id=?", activity);
                }
            }
        }
    }

    private static void assertSingleReader(org.apache.kafka.clients.admin.Admin admin,
                                           org.springframework.kafka.listener.MessageListenerContainer listener,
                                           String group) throws Exception {
        var concurrent = org.junit.jupiter.api.Assertions.assertInstanceOf(
                org.springframework.kafka.listener.ConcurrentMessageListenerContainer.class, listener);
        assertEquals(1, concurrent.getConcurrency());
        assertEquals(1, concurrent.getContainers().size());
        assertEquals(1, admin.describeConsumerGroups(List.of(group)).all().get(5, TimeUnit.SECONDS).get(group).members().size());
    }

    private SeckillOrderMessage compatibilityOrder(boolean durable, long activity, long user) {
        String id = "compat-" + activity + "-" + user;
        var message = msg(id, activity, user);
        if (durable) {
            message.setDurableAdmission(true);
            message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
            message.setMerchantId(71L);
        } else {
            redisTemplate.opsForValue().set(RedisKey.seckillOrderToken(activity, id), id, Duration.ofMinutes(5));
        }
        return message;
    }

    private long publishCompatibilityOrder(String topic, SeckillOrderMessage message) throws Exception {
        return kafka.send(topic, 0, message.getOrderId(), message).get(10, TimeUnit.SECONDS).getRecordMetadata().offset() + 1;
    }

    private void awaitCompatibilityCommit(org.apache.kafka.clients.admin.Admin admin, String group,
                                          org.apache.kafka.common.TopicPartition shard, long next, SeckillOrderMessage order) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS).get(shard);
            assertNotNull(offset);
            assertEquals(next, offset.offset());
            assertNotNull(orderMapper.findOwned(order.getOrderId(), order.getUserId()));
        });
    }

    @Test
    void materializesStrictDurableBatchesAndAcceptsKafkaRedelivery() throws Exception {
        var first = durableOrder("durable-it-first", 501);
        var second = durableOrder("durable-it-second", 502);
        var next = durableOrder("durable-it-next", 503);
        try {
            orderService.createDurableSeckillOrders(List.of(first, first, second));
            assertEquals(SeckillOrderMessage.DURABLE_STOCK_BUCKET, orderMapper.findOwned(first.getOrderId(), 501).getStockBucket());
            assertEquals(71L, orderMapper.findOwned(second.getOrderId(), 502).getMerchantId());

            for (var message : List.of(first, second, next)) {
                kafka.send(CommonConstant.MQ_TOPIC_DURABLE_ORDER, message.getOrderId(), message).get(10, TimeUnit.SECONDS);
            }
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertNotNull(orderMapper.findOwned(next.getOrderId(), 503)));
            assertEquals(3, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM seckill_order WHERE activity_id=92210", Integer.class));
        } finally {
            jdbcTemplate.update("DELETE FROM seckill_order WHERE activity_id=92210");
        }
    }

    @Test
    void mysqlTriggerFailureRollsBackTheStrictBatchBeforeIsolatingTheBadIndex() {
        var prefix = durableOrder("durable-it-prefix", 511);
        var invalid = durableOrder("durable-it-invalid", 512);
        var suffix = durableOrder("durable-it-suffix", 513);
        jdbcTemplate.execute("""
                CREATE TRIGGER reject_durable_batch_record BEFORE INSERT ON seckill_order
                FOR EACH ROW SET NEW.user_id=IF(NEW.order_id='durable-it-invalid',NULL,NEW.user_id)
                """);
        try {
            var failure = assertThrows(SeckillOrderBatchFailure.class,
                    () -> orderService.createDurableSeckillOrders(List.of(prefix, invalid, suffix)));
            assertEquals(1, failure.index());
            assertTrue(failure.getCause() instanceof DataIntegrityViolationException);
            assertNotNull(orderMapper.findOwned(prefix.getOrderId(), 511));
            assertNull(orderMapper.findOwned(invalid.getOrderId(), 512));
            assertNull(orderMapper.findOwned(suffix.getOrderId(), 513));
            assertEquals(1, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM seckill_order WHERE activity_id=92210", Integer.class));
        } finally {
            jdbcTemplate.execute("DROP TRIGGER reject_durable_batch_record");
            jdbcTemplate.update("DELETE FROM seckill_order WHERE activity_id=92210");
        }
    }

    private SeckillOrderMessage durableOrder(String orderId, long userId) {
        var message = msg(orderId, 92210L, userId);
        message.setDurableAdmission(true);
        message.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        message.setMerchantId(71L);
        return message;
    }

    @Test
    void lostPaymentReplyReadsOnlyCommittedEvidenceWithoutConsumingTheRecoveryTask() {
        var row = new Delivery(910981L, "Receipt-Snapshot-A");
        var id = row.orderId();
        long buyer = row.userId();
        var amount = new BigDecimal("17.00");
        try {
            insertBatchPaymentOrder(row, 94981L, amount, null);
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), assertThrows(BizException.class,
                    () -> channel.receiptInSnapshot("receipt-snapshot-a", buyer)).getCode());
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), assertThrows(BizException.class,
                    () -> channel.receiptInSnapshot(id, buyer + 1)).getCode());
            transactions.executeWithoutResult(tx -> {
                assertEquals(1, paymentMapper.capture(buyer, id, amount));
                assertEquals(PaymentReceipt.State.UNCONFIRMED, channel.receiptInSnapshot(id, buyer).state());
            });
            var query = "SELECT next_attempt FROM local_channel_charge WHERE user_id=? AND order_id=?";
            var retry = jdbcTemplate.queryForObject(query, LocalDateTime.class, buyer, id);
            assertNotNull(retry);
            var captured = new PaymentReceipt(id, Long.toString(buyer), "NONE", "17.00", PaymentReceipt.State.CAPTURED);
            assertEquals(captured, channel.receiptInSnapshot(id, buyer));
            assertEquals(captured, channel.receiptInSnapshot(id, buyer));
            assertEquals(0, orderMapper.paymentStatus(id, buyer));
            assertNull(localPayments.detail(id, buyer));
            assertEquals(retry, jdbcTemplate.queryForObject(query, LocalDateTime.class, buyer, id));

            assertEquals(State.PAID, channel.apply(buyer, id, Event.CAPTURE, amount).state());
            assertEquals(PaymentReceipt.State.PAID, channel.receiptInSnapshot(id, buyer).state());
            assertEquals(1, jdbcTemplate.update("""
                    UPDATE order_payment_ledger SET paid_at=paid_at+INTERVAL 1 MICROSECOND
                    WHERE user_id=? AND order_id=?
                    """, buyer, id));
            assertEquals(PaymentReceipt.State.REVIEW, channel.receiptInSnapshot(id, buyer).state());
            assertEquals(1, jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id=?", buyer, id));
            assertEquals(PaymentReceipt.State.REVIEW, channel.receiptInSnapshot(id, buyer).state());
            assertNull(paymentMapper.charge(buyer, id));
        } finally {
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", buyer, id);
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void localChannelReconcilesIndependentCommitsAndResumesRefundAfterProviderCredit() {
        String orderId = "channel-delay-77";
        long user = 900077L;
        BigDecimal price = new BigDecimal("17.00");
        jdbcTemplate.update("""
                INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,status,create_time)
                VALUES(?,?,77,17,17,0,NOW())
                """, orderId, user);
        try {
            channel.capture(user, orderId, price);
            assertEquals("MISSING_MERCHANT", localPayments.statement(user, "", 1).records().get(0).result());
            assertThrows(BizException.class, () -> channel.apply(user, orderId, Event.CAPTURE, BigDecimal.ONE));
            assertEquals("MISSING_MERCHANT", localPayments.statement(user, "", 1).records().get(0).result());
            assertEquals(State.PAID, channel.apply(user, orderId, Event.CAPTURE, price).state());
            assertEquals(State.PAID, channel.apply(user, orderId, Event.CAPTURE, price).state());
            channel.requestRefund(user, orderId);
            assertEquals(PaymentReceipt.State.REFUND_PENDING, channel.receiptInSnapshot(orderId, user).state());
            channel.refundAtChannel(user, orderId, null);
            assertEquals(PaymentReceipt.State.REFUND_PENDING, channel.receiptInSnapshot(orderId, user).state());
            assertEquals("PENDING_REFUND", localPayments.statement(user, "", 1).records().get(0).result());
            assertEquals(State.REFUNDED, localPayments.deliver(user, orderId).state());
            assertEquals(PaymentReceipt.State.REFUNDED, channel.receiptInSnapshot(orderId, user).state());
            assertEquals(State.REFUNDED, localPayments.refund(orderId, user).state());
            assertEquals(price, localPayments.detail(orderId, user).refundedAmount());
            assertEquals("MATCH", localPayments.statement(user, "", 1).records().get(0).result());
            assertEquals(1, orderMapper.findOwned(orderId, user).getStatus());
            assertEquals(1, jdbcTemplate.queryForObject("SELECT COUNT(*) FROM local_channel_charge WHERE user_id = ?", Integer.class, user));
        } finally {
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id = ? AND order_id = ?", user, orderId);
            jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id = ? AND order_id = ?", user, orderId);
            jdbcTemplate.update("DELETE FROM seckill_order WHERE user_id = ? AND order_id = ?", user, orderId);
        }
    }

    @Test
    void confirmationJoinsOnlyTheOwnersLedgerAndRequiresChannelEvidence() {
        transactions.executeWithoutResult(tx -> {
            tx.setRollbackOnly();
            var orderId = "channel-scope-79";
            long owner = 900079L;
            long other = 900080L;
            var price = new BigDecimal("17.00");
            var otherPrice = new BigDecimal("19.00");
            var paidAt = LocalDateTime.of(2026, 1, 1, 9, 0, 0, 123456000);
            paymentMapper.capture(owner, orderId, price);
            paymentMapper.enter(other, orderId, otherPrice, paidAt, State.PAID, Reason.SETTLED);
            assertEquals(paymentMapper.charge(owner, orderId), paymentMapper.confirmation(owner, orderId).charge());
            assertNull(paymentMapper.confirmation(owner, orderId).ledger());
            assertNull(paymentMapper.confirmation(other, orderId));
            paymentMapper.capture(other, orderId, otherPrice);
            assertEquals(paymentMapper.charge(other, orderId), paymentMapper.confirmation(other, orderId).charge());
            assertEquals(paymentMapper.ledger(other, orderId), paymentMapper.confirmation(other, orderId).ledger());
            paymentMapper.refund(other, orderId);
            paymentMapper.finishRefund(other, orderId, paidAt.plusSeconds(1));
            assertEquals(paymentMapper.charge(other, orderId), paymentMapper.confirmation(other, orderId).charge());
            assertEquals(paymentMapper.ledger(other, orderId), paymentMapper.confirmation(other, orderId).ledger());
            assertNull(paymentMapper.confirmation(owner, orderId).ledger());
            assertNull(paymentMapper.confirmation(owner, "CHANNEL-SCOPE-79"));
        });
    }

    @Test
    void paymentBatchRejectsCrossedOwnersAndCaseAliasesAndCapturesLockedAmountsOnce() {
        var first = new Delivery(910031L, "d3-charge-a");
        var second = new Delivery(910032L, "d3-charge-b");
        var extra = new Delivery(910033L, "d3-charge-c");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("15.50");
        try {
            insertBatchPaymentOrder(first, 94301L, total, null);
            insertBatchPaymentOrder(second, 94301L, total, discounted);
            insertBatchPaymentOrder(extra, 94301L, total, null);
            assertFalse(channel.captureBatch(List.of(new Delivery(first.userId(), second.orderId()),
                    new Delivery(second.userId(), first.orderId()))));
            assertFalse(channel.captureBatch(List.of(new Delivery(first.userId(), "D3-CHARGE-A"), second)));
            assertNull(paymentMapper.charge(first.userId(), first.orderId()));
            assertNull(paymentMapper.charge(second.userId(), second.orderId()));

            assertTrue(channel.captureBatch(List.of(second, first)));
            assertEquals(total, paymentMapper.charge(first.userId(), first.orderId()).capturedAmount());
            assertEquals(discounted, paymentMapper.charge(second.userId(), second.orderId()).capturedAmount());
            assertEquals(5_000_000L, jdbcTemplate.queryForObject("""
                    SELECT TIMESTAMPDIFF(MICROSECOND, captured_at, next_attempt) FROM local_channel_charge
                    WHERE user_id=? AND order_id=?
                    """, Long.class, second.userId(), second.orderId()));
            assertEquals(0, orderMapper.findOwned(first.orderId(), first.userId()).getStatus());
            assertNull(paymentMapper.ledger(first.userId(), first.orderId()));

            var captured = paymentMapper.charge(first.userId(), first.orderId());
            assertFalse(channel.captureBatch(List.of(extra, first)));
            assertEquals(captured, paymentMapper.charge(first.userId(), first.orderId()));
            assertNull(paymentMapper.charge(extra.userId(), extra.orderId()));
        } finally {
            deleteBatchPaymentOrders(first, second, extra);
        }
    }

    @Test
    void confirmedBatchRejectsStaleCouponThenReplaysAfterChannelCommitWithoutASecondCharge() {
        var first = new Delivery(910071L, "confirm-batch-a");
        var second = new Delivery(910072L, "confirm-batch-b");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("15.50");
        try {
            insertBatchPaymentOrder(first, 94331L, total, null);
            insertBatchPaymentOrder(second, 94332L, total, discounted);
            jdbcTemplate.update("UPDATE seckill_order SET coupon_id = 705, discount_amount = 1.50 WHERE order_id = ? AND user_id = ?",
                    second.orderId(), second.userId());
            var one = new LocalPaymentTransactions.ConfirmedCapture(first, new ConfirmedPayment(total, null));
            var two = new LocalPaymentTransactions.ConfirmedCapture(second, new ConfirmedPayment(discounted, 705L));
            var stale = new LocalPaymentTransactions.ConfirmedCapture(second, new ConfirmedPayment(discounted, 706L));
            assertFalse(channel.captureConfirmedBatch(List.of(stale, one)));
            assertNull(paymentMapper.charge(first.userId(), first.orderId()));
            assertNull(paymentMapper.charge(second.userId(), second.orderId()));
            assertTrue(channel.captureConfirmedBatch(List.of(two, one)));
            var original = paymentMapper.charge(second.userId(), second.orderId());
            assertEquals(discounted, original.capturedAmount());
            assertNull(paymentMapper.ledger(second.userId(), second.orderId()));
            assertFalse(channel.captureConfirmedBatch(List.of(one, two)));
            localPayments.payConfirmed(second.orderId(), second.userId(), two.confirmation());
            localPayments.deliver(first.userId(), first.orderId());
            assertEquals(original, paymentMapper.charge(second.userId(), second.orderId()));
            assertEquals(1, orderMapper.findOwned(first.orderId(), first.userId()).getStatus());
            assertEquals(1, orderMapper.findOwned(second.orderId(), second.userId()).getStatus());
        } finally {
            for (var row : List.of(first, second)) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            }
            deleteBatchPaymentOrders(first, second);
        }
    }

    private LocalPaymentTransactions wideCaptureChannel(MeterRegistry meters) {
        var environment = new MockEnvironment().withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.guarded-batches", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100")
                .withProperty("mall.order.payment.guarded-batch-limit", "32")
                .withProperty("mall.order.payment.merchant-bulk-sql", "true");
        var proxy = new ProxyFactory(new LocalPaymentTransactions(orderMapper, paymentMapper, environment, meters));
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(transactions.getTransactionManager());
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        return (LocalPaymentTransactions) proxy.getProxy();
    }

    @Test
    void guardedWideBatchRollsBackConflictsAndPostsExactlyOnce() {
        var meters = new SimpleMeterRegistry();
        var owners = new ArrayList<Delivery>();
        var requests = new ArrayList<LocalPaymentTransactions.ConfirmedCapture>();
        try {
            var wide = wideCaptureChannel(meters);
            var total = new BigDecimal("17.00");
            for (int i = 0; i < 33; i++) {
                var owner = new Delivery(915800L + i, "guarded-width-" + i);
                owners.add(owner);
                Long coupon = i % 2 == 0 ? null : 950000L + i;
                var price = coupon == null ? total : new BigDecimal("15.50");
                insertBatchPaymentOrder(owner, 94580L, total, coupon == null ? null : price);
                if (coupon != null) {
                    jdbcTemplate.update("UPDATE seckill_order SET coupon_id=?,discount_amount=1.50 WHERE order_id=?", coupon, owner.orderId());
                }
                requests.add(new LocalPaymentTransactions.ConfirmedCapture(owner, new ConfirmedPayment(price, coupon)));
            }
            var batch = requests.subList(0, 32);
            assertFalse(channel.tryConfirmedCaptureBatch(requests.subList(0, 17)));
            assertFalse(wide.tryConfirmedCaptureBatch(requests));
            var last = owners.get(31);
            var duplicate = new ArrayList<>(batch);
            duplicate.set(31, batch.get(0));
            assertFalse(wide.tryConfirmedCaptureBatch(duplicate));
            jdbcTemplate.update("UPDATE seckill_order SET status=2 WHERE order_id=?", last.orderId());
            assertFalse(wide.tryConfirmedCaptureBatch(batch));
            assertEquals(32, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM seckill_order WHERE user_id BETWEEN 915800 AND 915832 AND status=0", Integer.class));
            jdbcTemplate.update("UPDATE seckill_order SET status=0 WHERE order_id=?", last.orderId());
            assertEquals(1, paymentMapper.capture(last.userId(), last.orderId(), batch.get(31).confirmation().payAmount()));
            assertFalse(wide.tryConfirmedCaptureBatch(batch));
            assertEquals(33, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM seckill_order WHERE user_id BETWEEN 915800 AND 915832 AND status=0", Integer.class));
            assertEquals(1, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id BETWEEN 915800 AND 915832", Integer.class));
            assertEquals(1, jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id=?", last.userId(), last.orderId()));
            assertTrue(wide.tryConfirmedCaptureBatch(batch));
            assertFalse(wide.tryConfirmedCaptureBatch(batch));
            assertFalse(wide.tryConfirmedCaptureBatch(requests.subList(1, 33)));
            var extra = owners.get(32);
            assertEquals(0, orderMapper.paymentStatus(extra.orderId(), extra.userId()));
            assertNull(paymentMapper.charge(extra.userId(), extra.orderId()));
            assertThrows(IllegalArgumentException.class, () -> wide.postCapturedBatch(owners.subList(0, 17)));
            for (int offset : List.of(0, 16)) {
                var part = owners.subList(offset, offset + 16);
                assertEquals(16, wide.postCapturedBatch(part));
                assertEquals(0, wide.postCapturedBatch(part));
            }
            assertFalse(wide.tryConfirmedCaptureBatch(batch));
            for (var request : batch) {
                var owner = request.delivery();
                var charge = paymentMapper.charge(owner.userId(), owner.orderId());
                var ledger = paymentMapper.ledger(owner.userId(), owner.orderId());
                assertEquals(1, orderMapper.paymentStatus(owner.orderId(), owner.userId()));
                assertEquals(request.confirmation().payAmount(), charge.capturedAmount());
                assertEquals(charge.capturedAmount(), ledger.capturedAmount());
                assertEquals(State.PAID, ledger.state());
                assertEquals(Reason.SETTLED, ledger.reason());
            }
        } finally {
            meters.close();
            for (var row : owners) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            }
            deleteBatchPaymentOrders(owners.toArray(Delivery[]::new));
        }
    }

    private LocalPaymentTransactions wideMerchantChannel(MeterRegistry meters) {
        var environment = new MockEnvironment()
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.merchant-bulk-sql", "true")
                .withProperty("mall.order.payment.merchant-batch-size", "32");
        var proxy = new ProxyFactory(new LocalPaymentTransactions(orderMapper, paymentMapper, environment, meters));
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(transactions.getTransactionManager());
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        return (LocalPaymentTransactions) proxy.getProxy();
    }

    @Test
    void merchantWideBatchPostsOnceAndReplaysInMysql() {
        var meters = new SimpleMeterRegistry();
        var owners = new ArrayList<Delivery>();
        var total = new BigDecimal("17.00");
        try {
            var wide = wideMerchantChannel(meters);
            for (int i = 0; i < 50; i++) {
                var owner = new Delivery(915900L + i, "merchant-wide-" + i);
                owners.add(owner);
                insertBatchPaymentOrder(owner, 94590L, total, total);
                assertEquals(PostingAction.PUBLISH,
                        channel.captureForDelivery(owner.userId(), owner.orderId(), new ConfirmedPayment(total, null)));
            }
            var batch17 = owners.subList(0, 17);
            var batch32 = owners.subList(17, 49);
            assertThrows(IllegalArgumentException.class, () -> channel.postCapturedBatch(batch17));
            assertThrows(IllegalArgumentException.class, () -> wide.postCapturedBatch(owners.subList(0, 33)));

            assertEquals(17, wide.postCapturedBatch(batch17));
            assertEquals(0, wide.postCapturedBatch(batch17));
            assertEquals(1, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
            assertEquals(17, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
            assertEquals(1, meters.get("mall.order.payment.merchant.large.batches").counter().count());
            assertEquals(17, meters.get("mall.order.payment.merchant.large.rows").counter().count());

            jdbcTemplate.execute("""
                    CREATE TRIGGER reject_wide_merchant_ledger BEFORE INSERT ON order_payment_ledger
                    FOR EACH ROW BEGIN
                        IF NEW.user_id = 915948 AND NEW.order_id = 'merchant-wide-48' THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Reject wide merchant ledger';
                        END IF;
                    END
                    """);
            try {
                assertThrows(DataAccessException.class, () -> wide.postCapturedBatch(batch32));
                assertEquals(32, jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM seckill_order WHERE user_id BETWEEN 915917 AND 915948 AND status=3",
                        Integer.class));
                assertEquals(0, jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_payment_ledger WHERE user_id BETWEEN 915917 AND 915948",
                        Integer.class));
                assertEquals(32, jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM local_channel_charge WHERE user_id BETWEEN 915917 AND 915948 AND next_attempt IS NOT NULL",
                        Integer.class));
                assertEquals(1, meters.get("mall.order.payment.merchant.large.batches").counter().count());
                assertEquals(17, meters.get("mall.order.payment.merchant.large.rows").counter().count());
            } finally {
                jdbcTemplate.execute("DROP TRIGGER reject_wide_merchant_ledger");
            }

            assertEquals(32, wide.postCapturedBatch(batch32));
            assertEquals(0, wide.postCapturedBatch(batch32));
            assertEquals(2, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
            assertEquals(49, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
            assertEquals(2, meters.get("mall.order.payment.merchant.large.batches").counter().count());
            assertEquals(49, meters.get("mall.order.payment.merchant.large.rows").counter().count());

            var mixed32 = owners.subList(18, 50);
            assertEquals(1, wide.postCapturedBatch(mixed32));
            assertEquals(0, wide.postCapturedBatch(mixed32));
            assertEquals(2, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
            assertEquals(49, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
            assertEquals(2, meters.get("mall.order.payment.merchant.large.batches").counter().count());
            assertEquals(49, meters.get("mall.order.payment.merchant.large.rows").counter().count());

            assertEquals(0, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id BETWEEN 915900 AND 915949 AND next_attempt IS NOT NULL",
                    Integer.class));
            for (var owner : owners) {
                var charge = paymentMapper.charge(owner.userId(), owner.orderId());
                var ledger = paymentMapper.ledger(owner.userId(), owner.orderId());
                assertEquals(1, orderMapper.paymentStatus(owner.orderId(), owner.userId()));
                assertEquals(total, charge.capturedAmount());
                assertEquals(total, ledger.capturedAmount());
                assertEquals(charge.capturedAt(), ledger.paidAt());
                assertEquals(State.PAID, ledger.state());
                assertEquals(Reason.SETTLED, ledger.reason());
            }
        } finally {
            meters.close();
            for (var row : owners) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            }
            deleteBatchPaymentOrders(owners.toArray(Delivery[]::new));
        }
    }

    @Test
    void guardedBatchRollsBackPartialSelectionDuplicateChargeAndDeliveryFailureBeforeRetry() {
        var first = new Delivery(910081L, "guarded-r-a");
        var second = new Delivery(910082L, "guarded-r-b");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("15.50");
        var one = new LocalPaymentTransactions.ConfirmedCapture(first, new ConfirmedPayment(total, null));
        var two = new LocalPaymentTransactions.ConfirmedCapture(second, new ConfirmedPayment(discounted, 705L));
        var batch = List.of(two, one);
        try {
            insertBatchPaymentOrder(first, 94381L, total, null);
            insertBatchPaymentOrder(second, 94382L, total, discounted);
            jdbcTemplate.update("UPDATE seckill_order SET coupon_id=705, discount_amount=1.50 WHERE order_id=?", second.orderId());
            var stale = new LocalPaymentTransactions.ConfirmedCapture(second, new ConfirmedPayment(discounted, 706L));
            var alias = new LocalPaymentTransactions.ConfirmedCapture(
                    new Delivery(second.userId(), "GUARDED-R-B"), two.confirmation());
            assertFalse(channel.tryConfirmedCaptureBatch(List.of(one, stale)));
            assertFalse(channel.tryConfirmedCaptureBatch(List.of(one, alias)));
            assertEquals(0, orderMapper.paymentStatus(first.orderId(), first.userId()));
            assertEquals(0, orderMapper.paymentStatus(second.orderId(), second.userId()));
            assertEquals(1, paymentMapper.capture(second.userId(), second.orderId(), discounted));
            assertFalse(channel.tryConfirmedCaptureBatch(batch));
            assertNull(paymentMapper.charge(first.userId(), first.orderId()));
            assertEquals(0, orderMapper.paymentStatus(first.orderId(), first.userId()));
            assertEquals(0, orderMapper.paymentStatus(second.orderId(), second.userId()));
            assertEquals(1, jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id=?",
                    second.userId(), second.orderId()));
            jdbcTemplate.execute("""
                    CREATE TRIGGER reject_guarded_batch_charge BEFORE INSERT ON local_channel_charge
                    FOR EACH ROW BEGIN
                        IF NEW.user_id = 910082 AND NEW.order_id = 'guarded-r-b' THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Reject guarded second charge';
                        END IF;
                    END
                    """);
            try {
                assertThrows(DataAccessException.class, () -> channel.tryConfirmedCaptureBatch(batch));
                for (var row : List.of(first, second)) {
                    assertNull(paymentMapper.charge(row.userId(), row.orderId()));
                    assertEquals(0, orderMapper.paymentStatus(row.orderId(), row.userId()));
                }
            } finally {
                jdbcTemplate.execute("DROP TRIGGER reject_guarded_batch_charge");
            }
            assertTrue(channel.tryConfirmedCaptureBatch(batch));
            assertFalse(channel.tryConfirmedCaptureBatch(batch));
            assertEquals(total, paymentMapper.charge(first.userId(), first.orderId()).capturedAmount());
            assertEquals(discounted, paymentMapper.charge(second.userId(), second.orderId()).capturedAmount());
            assertEquals(2, channel.postCapturedBatch(List.of(first, second)));
            assertEquals(0, channel.postCapturedBatch(List.of(first, second)));
            for (var row : List.of(first, second)) {
                assertEquals(1, orderMapper.paymentStatus(row.orderId(), row.userId()));
                assertNotNull(paymentMapper.ledger(row.userId(), row.orderId()));
            }
        } finally {
            for (var row : List.of(first, second)) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            }
            deleteBatchPaymentOrders(first, second);
        }
    }

    @Test
    void overlappingGuardedBatchesOnlyChargeTheSharedOrderOnce() throws Exception {
        var left = new Delivery(910085L, "overlap-a");
        var right = new Delivery(910086L, "overlap-b");
        var shared = new Delivery(910087L, "overlap-z");
        var price = new ConfirmedPayment(new BigDecimal("17.00"), null);
        var first = new LocalPaymentTransactions.ConfirmedCapture(left, price);
        var second = new LocalPaymentTransactions.ConfirmedCapture(right, price);
        var last = new LocalPaymentTransactions.ConfirmedCapture(shared, price);
        var workers = Executors.newFixedThreadPool(2);
        var start = new java.util.concurrent.CyclicBarrier(2);
        try {
            for (var buyer : List.of(left, right, shared)) {
                insertBatchPaymentOrder(buyer, 94387L, price.payAmount(), null);
            }
            var a = workers.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return channel.tryConfirmedCaptureBatch(List.of(last, first));
            });
            var b = workers.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return channel.tryConfirmedCaptureBatch(List.of(second, last));
            });
            boolean firstWon = a.get(10, TimeUnit.SECONDS);
            assertTrue(firstWon != b.get(10, TimeUnit.SECONDS));
            var missed = firstWon ? right : left;
            for (var buyer : List.of(shared, firstWon ? left : right)) {
                assertEquals(3, orderMapper.paymentStatus(buyer.orderId(), buyer.userId()));
                assertEquals(price.payAmount(), paymentMapper.charge(buyer.userId(), buyer.orderId()).capturedAmount());
            }
            assertEquals(0, orderMapper.paymentStatus(missed.orderId(), missed.userId()));
            assertNull(paymentMapper.charge(missed.userId(), missed.orderId()));
            assertTrue(channel.tryConfirmedCapture(missed.userId(), missed.orderId(), price));
            assertFalse(channel.tryConfirmedCaptureBatch(List.of(first, second)));
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(left, right, shared);
        }
    }

    @Test
    void guardedBatchRechecksDeadlineAfterWaitingForAnotherOrder() throws Exception {
        var first = new Delivery(910083L, "guarded-w-a");
        var second = new Delivery(910084L, "guarded-w-b");
        var amount = new BigDecimal("17.00");
        var price = new ConfirmedPayment(amount, null);
        var batch = List.of(new LocalPaymentTransactions.ConfirmedCapture(second, price),
                new LocalPaymentTransactions.ConfirmedCapture(first, price));
        try {
            insertBatchPaymentOrder(first, 94383L, amount, null);
            insertBatchPaymentOrder(second, 94384L, amount, null);
            jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW() - INTERVAL 892 SECOND WHERE order_id=?", first.orderId());
            assertFalse(captureBatchWhileSecondOrderIsLocked(first, second, () -> {
                assertTrue(beforePaymentDeadline(first));
                await().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(10))
                        .until(() -> !beforePaymentDeadline(first));
            }, () -> channel.tryConfirmedCaptureBatch(batch)));
            for (var row : List.of(first, second)) {
                assertEquals(0, orderMapper.paymentStatus(row.orderId(), row.userId()));
                assertNull(paymentMapper.charge(row.userId(), row.orderId()));
            }
        } finally {
            deleteBatchPaymentOrders(first, second);
        }
    }

    @Test
    void paymentBatchRollsBackAllChargesAfterInsertFailureAndCanBeRetried() {
        var first = new Delivery(910034L, "d3-fault-a");
        var second = new Delivery(910035L, "d3-fault-b");
        var total = new BigDecimal("17.00");
        try {
            insertBatchPaymentOrder(first, 94302L, total, null);
            insertBatchPaymentOrder(second, 94302L, total, null);
            jdbcTemplate.execute("""
                    CREATE TRIGGER reject_payment_batch_charge BEFORE INSERT ON local_channel_charge
                    FOR EACH ROW BEGIN
                        IF NEW.user_id = 910035 AND NEW.order_id = 'd3-fault-b' THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Reject second D3 charge';
                        END IF;
                    END
                    """);
            try {
                assertThrows(DataAccessException.class, () -> channel.captureBatch(List.of(second, first)));
                assertNull(paymentMapper.charge(first.userId(), first.orderId()));
                assertNull(paymentMapper.charge(second.userId(), second.orderId()));
            } finally {
                jdbcTemplate.execute("DROP TRIGGER reject_payment_batch_charge");
            }
            assertTrue(channel.captureBatch(List.of(second, first)));
            assertEquals(total, paymentMapper.charge(first.userId(), first.orderId()).capturedAmount());
            assertEquals(total, paymentMapper.charge(second.userId(), second.orderId()).capturedAmount());
        } finally {
            deleteBatchPaymentOrders(first, second);
        }
    }

    @Test
    void paymentBatchSeesAChargeCommittedWhileItWaitsForTheOrderLock() throws Exception {
        var first = new Delivery(910036L, "d3-wait-charge-a");
        var second = new Delivery(910037L, "d3-wait-charge-b");
        var total = new BigDecimal("17.00");
        try {
            insertBatchPaymentOrder(first, 94303L, total, null);
            insertBatchPaymentOrder(second, 94303L, total, null);
            assertFalse(captureBatchWhileSecondOrderIsLocked(first, second,
                    () -> assertEquals(1, paymentMapper.capture(second.userId(), second.orderId(), total))));
            assertNull(paymentMapper.charge(first.userId(), first.orderId()));
            assertEquals(total, paymentMapper.charge(second.userId(), second.orderId()).capturedAmount());
        } finally {
            deleteBatchPaymentOrders(first, second);
        }
    }

    @Test
    void paymentBatchRechecksDatabaseDeadlineAfterTheLastOrderLockWait() throws Exception {
        var first = new Delivery(910038L, "d3-wait-expiry-a");
        var second = new Delivery(910039L, "d3-wait-expiry-b");
        var total = new BigDecimal("17.00");
        try {
            insertBatchPaymentOrder(first, 94304L, total, null);
            insertBatchPaymentOrder(second, 94304L, total, null);
            jdbcTemplate.update("UPDATE seckill_order SET create_time = NOW() - INTERVAL 892 SECOND WHERE order_id = ?", first.orderId());
            assertFalse(captureBatchWhileSecondOrderIsLocked(first, second, () -> {
                assertTrue(beforePaymentDeadline(first));
                await().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(10))
                        .until(() -> !beforePaymentDeadline(first));
            }));
            assertNull(paymentMapper.charge(first.userId(), first.orderId()));
            assertNull(paymentMapper.charge(second.userId(), second.orderId()));
        } finally {
            deleteBatchPaymentOrders(first, second);
        }
    }

    @Test
    void twoBatchesSharingAnOrderCanChargeItOnlyOnceAndRetryTheUnwrittenPair() throws Exception {
        var left = new Delivery(910041L, "capture-pair-a");
        var right = new Delivery(910042L, "capture-pair-b");
        var shared = new Delivery(910043L, "capture-pair-z");
        var price = new BigDecimal("17.00");
        var discounted = new BigDecimal("13.25");
        var probe = new TransactionTemplate(transactions.getTransactionManager());
        probe.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        var workers = Executors.newFixedThreadPool(2);
        try {
            insertBatchPaymentOrder(left, 94305L, price, null);
            insertBatchPaymentOrder(right, 94305L, price, null);
            insertBatchPaymentOrder(shared, 94305L, price, discounted);
            var pending = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockOrderForPayment(shared.orderId(), shared.userId()));
                var first = workers.submit(() -> channel.captureBatch(List.of(shared, left)));
                var second = workers.submit(() -> channel.captureBatch(List.of(right, shared)));
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> orderLockHeld(left, probe) && orderLockHeld(right, probe));
                return List.of(first, second);
            });
            assertNotNull(pending);
            boolean firstCommitted = pending.get(0).get(10, TimeUnit.SECONDS);
            boolean secondCommitted = pending.get(1).get(10, TimeUnit.SECONDS);
            assertTrue(firstCommitted != secondCommitted);
            Delivery winner = firstCommitted ? left : right;
            Delivery retry = firstCommitted ? right : left;
            var original = paymentMapper.charge(shared.userId(), shared.orderId());
            assertEquals(discounted, original.capturedAmount());
            assertEquals(price, paymentMapper.charge(winner.userId(), winner.orderId()).capturedAmount());
            assertNull(paymentMapper.charge(retry.userId(), retry.orderId()));
            channel.capture(shared.userId(), shared.orderId(), null);
            channel.capture(retry.userId(), retry.orderId(), null);
            assertEquals(original, paymentMapper.charge(shared.userId(), shared.orderId()));
            assertEquals(price, paymentMapper.charge(retry.userId(), retry.orderId()).capturedAmount());
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(left, right, shared);
        }
    }

    private boolean captureBatchWhileSecondOrderIsLocked(Delivery first, Delivery second, Runnable onLockWait) throws Exception {
        return captureBatchWhileSecondOrderIsLocked(first, second, onLockWait, () -> channel.captureBatch(List.of(second, first)));
    }

    private boolean captureBatchWhileSecondOrderIsLocked(Delivery first, Delivery second, Runnable onLockWait,
                                                         java.util.concurrent.Callable<Boolean> operation) throws Exception {
        var probe = new TransactionTemplate(transactions.getTransactionManager());
        probe.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        var worker = Executors.newSingleThreadExecutor();
        try {
            var batch = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockOrderForPayment(second.orderId(), second.userId()));
                var pending = worker.submit(operation);
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(4))
                        .until(() -> orderLockHeld(first, probe));
                onLockWait.run();
                return pending;
            });
            assertNotNull(batch);
            return batch.get(10, TimeUnit.SECONDS);
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private boolean orderLockHeld(Delivery order, TransactionTemplate probe) {
        return Boolean.TRUE.equals(probe.execute(tx -> {
            try {
                jdbcTemplate.queryForObject("SELECT order_id FROM seckill_order WHERE order_id = ? AND user_id = ? FOR UPDATE NOWAIT",
                        String.class, order.orderId(), order.userId());
                return false;
            } catch (DataAccessException failure) {
                if (failure.getMostSpecificCause() instanceof SQLException sql && sql.getErrorCode() == 3572) {
                    return true;
                }
                throw failure;
            }
        }));
    }

    private boolean beforePaymentDeadline(Delivery order) {
        return Boolean.TRUE.equals(jdbcTemplate.queryForObject("""
                SELECT create_time > DATE_SUB(NOW(), INTERVAL 15 MINUTE)
                FROM seckill_order WHERE order_id = ? AND user_id = ?
                """, Boolean.class, order.orderId(), order.userId()));
    }

    private void insertBatchPaymentOrder(Delivery order, long activity, BigDecimal total, BigDecimal payAmount) {
        jdbcTemplate.update("""
                INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,pay_amount,status,create_time)
                VALUES(?,?,?,?,?,?,0,NOW())
                """, order.orderId(), order.userId(), activity, total, total, payAmount);
    }

    private void deleteBatchPaymentOrders(Delivery... orders) {
        for (Delivery order : orders) {
            jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id=?", order.userId(), order.orderId());
            jdbcTemplate.update("DELETE FROM seckill_order WHERE user_id=? AND order_id=?", order.userId(), order.orderId());
        }
    }

    @Test
    void singleUserCaptureWritesLockedSnapshotOnceReplaysAfterExpiryAndKeepsSeparateTransactions() {
        var order = new Delivery(910051L, "single-pay-a");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("14.35");
        try {
            insertBatchPaymentOrder(order, 94310L, total, discounted);
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> channel.capture(order.userId(), "SINGLE-PAY-A", null)).getCode());
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> channel.capture(order.userId() + 1, order.orderId(), null)).getCode());
            assertNull(paymentMapper.charge(order.userId(), order.orderId()));

            channel.capture(order.userId(), order.orderId(), null);
            var original = paymentMapper.charge(order.userId(), order.orderId());
            assertNotNull(original);
            assertEquals(discounted, original.capturedAmount());
            assertNull(original.refundedAt());
            assertEquals(5_000_000L, jdbcTemplate.queryForObject("""
                    SELECT TIMESTAMPDIFF(MICROSECOND, captured_at, next_attempt) FROM local_channel_charge
                    WHERE user_id=? AND order_id=?
                    """, Long.class, order.userId(), order.orderId()));
            assertEquals(0, orderMapper.findOwned(order.orderId(), order.userId()).getStatus());
            assertNull(paymentMapper.ledger(order.userId(), order.orderId()));

            jdbcTemplate.update("UPDATE seckill_order SET create_time = NOW() - INTERVAL 16 MINUTE WHERE order_id = ?", order.orderId());
            channel.capture(order.userId(), order.orderId(), null);
            channel.capture(order.userId(), order.orderId(), discounted);
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> channel.capture(order.userId(), order.orderId(), total)).getCode());
            assertEquals(original, paymentMapper.charge(order.userId(), order.orderId()));
            assertEquals(1, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=?",
                    Integer.class, order.userId(), order.orderId()));
        } finally {
            deleteBatchPaymentOrders(order);
        }
    }

    @Test
    void singleUserCaptureEnforcesExactKeyCaseOwnerStatusAndDatabaseClockBoundary() {
        long user = 910052L;
        var amount = new BigDecimal("14.35");
        transactions.executeWithoutResult(tx -> {
            jdbcTemplate.execute("SET timestamp = 1900000000");
            try {
                jdbcTemplate.update("""
                        INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,pay_amount,status,create_time)
                        VALUES ('single-pay-open', ?, 94311, 17, 17, 14.35, 0, NOW() - INTERVAL 899 SECOND),
                               ('single-pay-expired', ?, 94312, 17, 17, 14.35, 0, NOW() - INTERVAL 900 SECOND),
                               ('single-pay-paid', ?, 94313, 17, 17, 14.35, 1, NOW() - INTERVAL 899 SECOND),
                               ('single-pay-cancelled', ?, 94314, 17, 17, 14.35, 2, NOW() - INTERVAL 899 SECOND)
                        """, user, user, user, user);
                assertEquals(0, paymentMapper.captureIfPayable(user + 1, "single-pay-open", amount));
                assertEquals(0, paymentMapper.captureIfPayable(user, "SINGLE-PAY-OPEN", amount));
                assertEquals(0, paymentMapper.captureIfPayable(user, "single-pay-open ", amount));
                assertEquals(0, paymentMapper.captureIfPayable(user, "single-pay-expired", amount));
                assertEquals(0, paymentMapper.captureIfPayable(user, "single-pay-paid", amount));
                assertEquals(0, paymentMapper.captureIfPayable(user, "single-pay-cancelled", amount));
                assertEquals(1, paymentMapper.captureIfPayable(user, "single-pay-open", amount));
                assertEquals(amount, paymentMapper.charge(user, "single-pay-open").capturedAmount());
                assertNull(paymentMapper.charge(user, "single-pay-expired"));
                assertNull(paymentMapper.charge(user, "single-pay-paid"));
                assertNull(paymentMapper.charge(user, "single-pay-cancelled"));
            } finally {
                jdbcTemplate.execute("SET timestamp = 0");
                tx.setRollbackOnly();
            }
        });
    }

    @Test
    void singleUserCaptureRechecksDatabaseDeadlineAfterOrderLockWait() throws Exception {
        var order = new Delivery(910053L, "single-wait-expiry");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("14.35");
        var worker = Executors.newSingleThreadExecutor();
        try {
            insertBatchPaymentOrder(order, 94315L, total, discounted);
            jdbcTemplate.update("UPDATE seckill_order SET create_time = NOW() - INTERVAL 892 SECOND WHERE order_id = ?", order.orderId());
            var pending = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockOrderForPayment(order.orderId(), order.userId()));
                var call = worker.submit(() -> {
                    channel.capture(order.userId(), order.orderId(), null);
                    return null;
                });
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(order));
                assertTrue(beforePaymentDeadline(order));
                await().pollInSameThread().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(12))
                        .until(() -> !beforePaymentDeadline(order));
                assertFalse(call.isDone());
                return call;
            });
            assertNotNull(pending);
            var execution = assertThrows(ExecutionException.class, () -> pending.get(10, TimeUnit.SECONDS));
            assertTrue(execution.getCause() instanceof BizException biz
                    && biz.getCode() == ResultCode.ORDER_STATUS_INVALID.getCode());
            assertNull(paymentMapper.charge(order.userId(), order.orderId()));

            channel.capture(order.userId(), order.orderId(), discounted);
            var settled = localPayments.deliver(order.userId(), order.orderId());
            assertEquals(State.REFUNDED, settled.state());
            assertEquals(Reason.ORDER_CLOSED, settled.reason());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", order.userId(), order.orderId());
            deleteBatchPaymentOrders(order);
        }
    }

    @Test
    void singleUserCaptureSeesChargeCommittedWhileWaitingForOrderLock() throws Exception {
        var order = new Delivery(910054L, "single-wait-charge");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("14.35");
        var worker = Executors.newSingleThreadExecutor();
        try {
            insertBatchPaymentOrder(order, 94316L, total, discounted);
            var pending = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockOrderForPayment(order.orderId(), order.userId()));
                var call = worker.submit(() -> {
                    channel.capture(order.userId(), order.orderId(), null);
                    return null;
                });
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(order));
                assertFalse(call.isDone());
                assertEquals(1, paymentMapper.capture(order.userId(), order.orderId(), discounted));
                return call;
            });
            assertNotNull(pending);
            pending.get(10, TimeUnit.SECONDS);
            assertEquals(discounted, paymentMapper.charge(order.userId(), order.orderId()).capturedAmount());
            assertEquals(1, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=?",
                    Integer.class, order.userId(), order.orderId()));
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(order);
        }
    }

    private boolean waitingForSingleOrderLock(Delivery order) {
        Integer waiting = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM information_schema.processlist
                WHERE id <> CONNECTION_ID()
                  AND command = 'Query'
                  AND info LIKE '%FROM seckill_order%'
                  AND info LIKE '%FOR UPDATE%'
                  AND info LIKE ?
                """, Integer.class, "%" + order.orderId() + "%");
        return waiting != null && waiting > 0;
    }

    @Test
    void singleUserCaptureRollsBackOnInsertFailureAndAllowsExplicitRetry() {
        var order = new Delivery(910055L, "single-pay-fault");
        var total = new BigDecimal("17.00");
        var discounted = new BigDecimal("14.35");
        try {
            insertBatchPaymentOrder(order, 94317L, total, discounted);
            jdbcTemplate.execute("""
                    CREATE TRIGGER reject_single_payment_charge BEFORE INSERT ON local_channel_charge
                    FOR EACH ROW BEGIN
                        IF NEW.user_id = 910055 AND NEW.order_id = 'single-pay-fault' THEN
                            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Reject single capture charge';
                        END IF;
                    END
                    """);
            try {
                assertThrows(DataAccessException.class, () -> channel.capture(order.userId(), order.orderId(), null));
                assertNull(paymentMapper.charge(order.userId(), order.orderId()));
                assertEquals(0, orderMapper.findOwned(order.orderId(), order.userId()).getStatus());
            } finally {
                jdbcTemplate.execute("DROP TRIGGER reject_single_payment_charge");
            }
            channel.capture(order.userId(), order.orderId(), null);
            assertEquals(discounted, paymentMapper.charge(order.userId(), order.orderId()).capturedAmount());
        } finally {
            deleteBatchPaymentOrders(order);
        }
    }

    @Test
    void lateIncorrectAndReversedChargesCannotPayAnOrderOrPublishAPostSaleRefund() {
        long user = 900078L;
        BigDecimal price = new BigDecimal("17.00");
        for (String name : List.of("wrong", "late", "reversed")) {
            String id = "channel-matrix-" + name;
            jdbcTemplate.update("""
                    INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,status,create_time)
                    VALUES(?,?,?,17,17,0,NOW())
                    """, id, user, (long) name.hashCode());
            try {
                BigDecimal actual = name.equals("wrong") ? new BigDecimal("18.00") : price;
                channel.capture(user, id, actual);
                if (name.equals("late")) {
                    jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW()-INTERVAL 16 MINUTE WHERE order_id=?", id);
                }
                if (name.equals("reversed")) {
                    channel.refundAtChannel(user, id, actual);
                    channel.apply(user, id, Event.REFUND, actual);
                }
                var result = localPayments.deliver(user, id);
                assertEquals(State.REFUNDED, result.state());
                assertNull(result.paidAt());
                assertEquals(actual, result.refundedAmount());
                assertEquals(2, orderMapper.findOwned(id, user).getStatus());
                assertNull(jdbcTemplate.queryForObject("SELECT refund_notify_at FROM order_payment_ledger WHERE user_id=? AND order_id=?",
                        LocalDateTime.class, user, id));
                assertEquals(State.REFUNDED, channel.apply(user, id, Event.CAPTURE, actual).state());
            } finally {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", user, id);
                jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id=?", user, id);
                jdbcTemplate.update("DELETE FROM seckill_order WHERE user_id=? AND order_id=?", user, id);
            }
        }
    }

    @Test
    void snapshotKeepsFilteredRowsFromTheFirstReadThroughConcurrentCommits() throws Exception {
        String insert = """
                INSERT INTO seckill_order (order_id, user_id, activity_id, product_name, seckill_price, total_amount, status, create_time)
                VALUES (?, ?, 880090, 'snapshot', 20, 20, 1, '2090-01-01 00:00:00')
                """;
        try {
            List<Object[]> rows = new java.util.ArrayList<>();
            for (int i = 0; i <= 256; i++) {
                rows.add(new Object[]{"export-test-%03d".formatted(i), 880000 + i});
            }
            jdbcTemplate.batchUpdate(insert, rows);
            jdbcTemplate.update(insert, "export-test-end", 883000);
            jdbcTemplate.update("UPDATE seckill_order SET create_time='2090-01-02 00:00:00' WHERE order_id='export-test-end'");
            ByteArrayOutputStream output = new ByteArrayOutputStream() {
                private boolean committed;

                @Override
                public void write(byte[] bytes) throws java.io.IOException {
                    if (!committed) {
                        CompletableFuture.runAsync(() -> {
                            jdbcTemplate.update("UPDATE seckill_order SET status=2 WHERE order_id='export-test-000'");
                            jdbcTemplate.update(insert, "export-test-000-new", 881000);
                        }).orTimeout(10, TimeUnit.SECONDS).join();
                        committed = true;
                    }
                    super.write(bytes);
                }
            };
            LocalDateTime from = LocalDateTime.of(2090, 1, 1, 0, 0);
            snapshotWriter.write(1, from, from.plusDays(1), output);
            String contents = output.toString(StandardCharsets.UTF_8);
            assertEquals(257, contents.lines().filter(line -> line.contains("export-test-")).count());
            assertTrue(contents.contains("\"export-test-000\""));
            assertFalse(contents.contains("export-test-000-new"));
        } finally {
            jdbcTemplate.update("DELETE FROM seckill_order WHERE activity_id=880090");
        }
    }

    @Test
    void jdbcSessionStateSurvivesPoolReuseAndRollsBackUncommittedWork() throws Exception {
        for (boolean local : List.of(false, true)) {
            JdbcSessionProbe.verify(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword(), local);
        }
    }

    @Test
    void orderListMergesShardsAndContinuesAfterLastReturnedOrder() throws Exception {
        jdbcTemplate.execute("CREATE TABLE seckill_order_page_0 LIKE seckill_order");
        jdbcTemplate.execute("CREATE TABLE seckill_order_page_1 LIKE seckill_order");
        try {
            LocalDateTime createdAt = jdbcTemplate.queryForObject("SELECT NOW()", LocalDateTime.class);
            jdbcTemplate.update("""
                    INSERT INTO seckill_order_page_0
                      (order_id, user_id, activity_id, seckill_price, total_amount, status, create_time)
                    VALUES ('104', 1000, 501, 25, 25, 0, ?), ('101', 1000, 502, 25, 25, 1, ?)
                    """, createdAt, createdAt);
            jdbcTemplate.update("""
                    INSERT INTO seckill_order_page_1
                      (order_id, user_id, activity_id, seckill_price, total_amount, status, create_time)
                    VALUES ('103', 1001, 501, 25, 25, 0, ?), ('102', 1001, 502, 25, 25, 1, ?)
                    """, createdAt, createdAt);
            MysqlDataSource mysql = new MysqlDataSource();
            mysql.setURL(MYSQL.getJdbcUrl());
            mysql.setUser(MYSQL.getUsername());
            mysql.setPassword(MYSQL.getPassword());
            byte[] rules = """
                    rules:
                      - !SHARDING
                        tables:
                          seckill_order:
                            actualDataNodes: ds.seckill_order_page_${0..1}
                            tableStrategy:
                              standard:
                                shardingColumn: user_id
                                shardingAlgorithmName: orders
                        shardingAlgorithms:
                          orders:
                            type: INLINE
                            props:
                              algorithm-expression: seckill_order_page_${user_id % 2}
                    """.getBytes(StandardCharsets.UTF_8);
            try (var sharded = (ShardingSphereDataSource)
                    YamlShardingSphereDataSourceFactory.createDataSource(Map.of("ds", mysql), rules)) {
                Configuration configuration = new Configuration(new Environment("sharded", new JdbcTransactionFactory(), sharded));
                configuration.setMapUnderscoreToCamelCase(true);
                configuration.addMapper(SeckillOrderMapper.class);
                try (var session = new SqlSessionFactoryBuilder().build(configuration).openSession()) {
                    var mapper = session.getMapper(SeckillOrderMapper.class);
                    assertNull(mapper.findOwned("104", 1001L));
                    assertNull(mapper.lockOwnedForPayment("104", 1001L));
                    assertEquals("104", mapper.findOwned("104", 1000L).getOrderId());
                    assertEquals("104", mapper.lockOwnedForPayment("104", 1000L));
                    assertEquals(0, mapper.pay("104", 1001L));
                    assertEquals(0, mapper.cancel("103", 1000L));
                    assertEquals(0, mapper.cancelExpired("104", 1000L));
                    assertEquals(1, mapper.pay("104", 1000L));
                    assertEquals(1, mapper.cancel("103", 1001L));
                    var paidEvents = mapper.pendingEvents(2, null, null, 10);
                    var cancelledEvents = mapper.pendingEvents(4, null, null, 10);
                    assertEquals(List.of("104"), paidEvents.stream().map(SeckillOrder::getOrderId).toList());
                    assertEquals(List.of("103"), cancelledEvents.stream().map(SeckillOrder::getOrderId).toList());
                    assertEquals(1, mapper.acknowledgeEvents(2, paidEvents));
                    assertEquals(0, mapper.acknowledgeEvents(2, paidEvents));
                    assertEquals(1, mapper.acknowledgeEvents(4, cancelledEvents));
                    session.rollback();
                    OrderListService queries = new OrderListService(mapper);
                    var first = queries.pageAll(null, 2, null);
                    assertEquals(List.of("104", "103"), first.records().stream().map(OrderListItem::orderId).toList());
                    assertNotNull(first.nextCursor());

                    var second = queries.pageAll(null, 2, first.nextCursor());
                    assertEquals(List.of("102", "101"), second.records().stream().map(OrderListItem::orderId).toList());
                    assertNull(second.nextCursor());

                    var mine = queries.pageForUser(1001L, 1, 2, null);
                    assertEquals(List.of("102"), mine.records().stream().map(OrderListItem::orderId).toList());

                    var conflict = batchOrder("105", 1000L, 501L, createdAt);
                    var even = batchOrder("106", 1000L, 503L, createdAt);
                    var odd = batchOrder("107", 1001L, 503L, createdAt);
                    var batch = List.of(conflict, even, odd);
                    assertEquals(2, mapper.insertBatchIgnore(batch));
                    assertEquals(List.of("106", "107"), mapper.findOwnedBatch(batch).stream()
                            .map(SeckillOrder::getOrderId).sorted().toList());
                    assertEquals(1000L, mapper.findOwned("106", 1000L).getUserId());
                    assertEquals(1001L, mapper.findOwned("107", 1001L).getUserId());
                    session.rollback();
                }
            }
        } finally {
            jdbcTemplate.execute("DROP TABLE seckill_order_page_0, seckill_order_page_1");
        }
    }

    private SeckillOrder batchOrder(String id, long userId, long activityId, LocalDateTime createdAt) {
        var order = new SeckillOrder();
        order.setOrderId(id);
        order.setUserId(userId);
        order.setActivityId(activityId);
        order.setSeckillPrice(BigDecimal.TEN);
        order.setQuantity(1);
        order.setTotalAmount(BigDecimal.TEN);
        order.setDiscountAmount(BigDecimal.ZERO);
        order.setPayAmount(BigDecimal.TEN);
        order.setStockBucket(0);
        order.setStatus(0);
        order.setStockRestored(0);
        order.setEventFlags(1);
        order.setCreateTime(createdAt);
        return order;
    }

    @Test
    void createCancelAndRebuy_shouldKeepPerOrderTokenIsolatedInRealMysqlAndRedis() {
        long actId = 2001L;
        long userId = 30001L;

        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(actId, 0), "1", Duration.ofMinutes(10));
        redisTemplate.opsForSet().add(RedisKey.seckillUsers(actId), String.valueOf(userId));
        redisTemplate.opsForValue().set(RedisKey.seckillOrderToken(actId, "ORD-IT-1"), "ORD-IT-1", Duration.ofMinutes(10));

        SeckillOrderMessage m1 = msg("ORD-IT-1", actId, userId);
        orderService.createSeckillOrder(m1);
        SeckillOrder created1 = orderMapper.selectById("ORD-IT-1");
        assertNotNull(created1);
        assertEquals(0, created1.getStatus());
        assertEquals("SKU-2026-001", created1.getProductCode());
        assertEquals(0, BigDecimal.ZERO.compareTo(created1.getDiscountAmount()));
        assertEquals(0, new BigDecimal("5999.00").compareTo(created1.getPayAmount()));

        assertEquals(orderService.queryByOrderId("ORD-IT-1", null), orderService.queryByOrderId("ORD-IT-1", userId));
        assertEquals(orderService.queryByOrderId("ORD-IT-1", null), orderService.queryResult(actId, userId, "ORD-IT-1"));
        assertNull(orderService.queryByOrderId("ORD-IT-1", userId + 1));
        assertEquals(1, orderMapper.applyCoupon(
                "ORD-IT-1", userId, 777L, new BigDecimal("200.00"), new BigDecimal("5799.00")));
        assertEquals(0, orderMapper.applyCoupon(
                "ORD-IT-1", userId, 888L, new BigDecimal("100.00"), new BigDecimal("5899.00")));
        SeckillOrder discounted1 = orderMapper.selectById("ORD-IT-1");
        assertEquals(777L, discounted1.getCouponId());
        assertEquals(0, new BigDecimal("200.00").compareTo(discounted1.getDiscountAmount()));
        assertEquals(0, new BigDecimal("5799.00").compareTo(discounted1.getPayAmount()));

        long outstanding = orderMapper.outstandingStockCountForCutover(actId);
        org.mockito.Mockito.when(admissions.releaseLegacy(actId, userId, "ORD-IT-1", 0))
                .thenReturn(com.mall.common.R.ok(false));
        orderService.cancel("ORD-IT-1", userId, false);
        SeckillOrder cancelled1 = orderMapper.selectById("ORD-IT-1");
        assertEquals(2, cancelled1.getStatus());
        assertEquals(0, cancelled1.getStockRestored());
        assertEquals(outstanding, orderMapper.outstandingStockCountForCutover(actId));
        org.mockito.Mockito.when(admissions.releaseLegacy(actId, userId, "ORD-IT-1", 0))
                .thenReturn(com.mall.common.R.ok(true));
        orderService.restoreStockForCancelledOrder(cancelled1);
        assertEquals(1, orderMapper.selectById("ORD-IT-1").getStockRestored());
        assertEquals(outstanding - 1, orderMapper.outstandingStockCountForCutover(actId));
        assertEquals("ORD-IT-1", orderService.queryResult(actId, userId, null).getOrderId());
        assertNull(orderService.queryResult(actId, userId, "ORD-IT-2"));

        redisTemplate.opsForValue().set(RedisKey.seckillOrderToken(actId, "ORD-IT-2"), "ORD-IT-2", Duration.ofMinutes(10));
        orderService.createSeckillOrder(m1);
        orderService.createSeckillOrder(msg("ORD-IT-2", actId, userId));

        SeckillOrder created2 = orderMapper.selectById("ORD-IT-2");
        assertNotNull(created2);
        assertEquals(0, created2.getStatus());
        assertEquals("ORD-IT-2", orderService.queryResult(actId, userId, "ORD-IT-2").getOrderId());
        assertNull(orderService.queryResult(actId, userId + 1, "ORD-IT-2"));
        assertNull(orderService.queryResult(actId + 1, userId, "ORD-IT-2"));
        assertEquals(orderService.queryByOrderId("ORD-IT-1", null), orderService.queryResult(actId, userId, "ORD-IT-1"));
        assertEquals(1, orderService.queryResult(actId, userId, "ORD-IT-1").getStockRestored());
        assertEquals(2, orderMapper.selectById("ORD-IT-1").getStatus());
    }

    @Test
    void recoverClaimedReservation_shouldCommitOrderOnceAndClearRecoveryIndex() {
        long activityId = 2002L;
        String stockKey = RedisKey.seckillStockBucket(activityId, 0);
        String dueKey = RedisKey.seckillReservationsDue(activityId);
        redisTemplate.opsForValue().set(stockKey, "1", Duration.ofMinutes(10));
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activityId), RedisKey.STATUS_ACTIVE, Duration.ofMinutes(10));
        SeckillOrderMessage message = msg("ORD-IT-RECOVER", activityId, 30002L);
        message.setReservationTracked(true);
        assertEquals(0L, reservations.reserve(message)[0]);
        assertTrue(reservations.claim(message));
        assertNull(orderMapper.selectById(message.getOrderId()));
        redisTemplate.opsForZSet().add(dueKey, message.getOrderId(), 1);

        orderService.createSeckillOrder(reservations.recover(activityId, message.getOrderId(), receipts::archive).orElseThrow());
        orderService.createSeckillOrder(message);

        SeckillOrder committed = orderMapper.selectById(message.getOrderId());
        assertNotNull(committed);
        assertEquals(0, committed.getStatus());
        assertEquals("SKU-2026-001", committed.getProductCode());
        assertEquals("0", redisTemplate.opsForValue().get(stockKey));
        assertFalse(redisTemplate.hasKey(dueKey));
    }

    @Test
    void paymentAndUserCancellationCanOnlyWinOnce() throws Exception {
        long activityId = 2097L;
        long userId = 31007L;
        String orderId = "ORD-PAY-CLOSE";
        String stock = RedisKey.seckillStockBucket(activityId, 0);
        redisTemplate.opsForValue().set(stock, "1");
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activityId), RedisKey.STATUS_ACTIVE);
        SeckillOrderMessage message = msg(orderId, activityId, userId);
        message.setReservationTracked(true);
        assertEquals(0L, reservations.reserve(message)[0]);
        orderService.createSeckillOrder(message);
        org.mockito.Mockito.when(admissions.releaseLegacy(activityId, userId, orderId, 0))
                .thenReturn(com.mall.common.R.ok(true));
        var start = new CyclicBarrier(2);
        var threads = Executors.newFixedThreadPool(2);
        try {
            var pay = threads.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                try {
                    orderService.pay(orderId, userId);
                    return true;
                } catch (BizException e) {
                    assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(), e.getCode());
                    return false;
                }
            });
            var close = threads.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                try {
                    orderService.cancel(orderId, userId, false);
                    return true;
                } catch (BizException e) {
                    assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(), e.getCode());
                    return false;
                }
            });
            boolean paid = pay.get(10, TimeUnit.SECONDS);
            assertEquals(!paid, close.get(10, TimeUnit.SECONDS));
            var persisted = orderMapper.selectById(orderId);
            assertEquals(paid ? 1 : 2, persisted.getStatus());
            assertEquals(paid ? 0 : 1, persisted.getStockRestored());
            org.mockito.Mockito.verify(admissions, paid ? org.mockito.Mockito.never() : org.mockito.Mockito.atLeastOnce())
                    .releaseLegacy(activityId, userId, orderId, 0);
        } finally {
            threads.shutdownNow();
        }
    }

    @Test
    void paymentDeadlineBelongsToTheDatabaseEvenBeforeTheTimeoutWorkerRuns() {
        long userId = 9007199254740993L;
        transactions.executeWithoutResult(tx -> {
            jdbcTemplate.execute("SET timestamp = 1900000000");
            try {
                jdbcTemplate.update("""
                        INSERT INTO seckill_order (order_id,user_id,activity_id,seckill_price,total_amount,status,create_time)
                        VALUES ('BEFORE-DEADLINE', ?, 3001, 5, 5, 0, NOW() - INTERVAL 899 SECOND),
                               ('AT-DEADLINE', ?, 3002, 5, 5, 0, NOW() - INTERVAL 900 SECOND)
                        """, userId, userId);
                assertEquals(0, orderMapper.cancelExpired("BEFORE-DEADLINE", userId));
                assertEquals(1, orderMapper.pay("BEFORE-DEADLINE", userId));
                assertEquals(0, orderMapper.pay("AT-DEADLINE", userId));
                assertEquals(0, orderMapper.applyCoupon("AT-DEADLINE", userId, 1L, BigDecimal.ONE, BigDecimal.TEN));
                assertEquals(0, orderMapper.findOwned("AT-DEADLINE", userId).getStatus());
                assertTrue(orderMapper.findExpiredUnpaid(1000).stream()
                        .anyMatch(order -> "AT-DEADLINE".equals(order.getOrderId())));
                assertEquals(1, orderMapper.cancelExpired("AT-DEADLINE", userId));
                assertEquals(0, orderMapper.cancelExpired("AT-DEADLINE", userId));
                assertEquals(4, orderMapper.findOwned("AT-DEADLINE", userId).getEventFlags());
            } finally {
                jdbcTemplate.execute("SET timestamp = 0");
                tx.setRollbackOnly();
            }
        });
    }

    @Test
    void releaseIsArchivedOnceEvenIfTheWorkerLosesItsFirstAcknowledgement() {
        long activityId = 2098L;
        long userId = 9007199254740993L;
        String orderId = "ORD-RELEASE";
        String key = RedisKey.seckillStockBucket(activityId, 0);
        redisTemplate.opsForValue().set(key, "1");
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activityId), RedisKey.STATUS_ACTIVE);
        SeckillOrderMessage message = msg(orderId, activityId, userId);
        message.setReservationTracked(true);
        assertEquals(0L, reservations.reserve(message)[0]);
        assertFalse(reservations.confirmClaimOrRelease(activityId, orderId));
        assertThrows(IllegalStateException.class, () -> reservations.recover(activityId, orderId, receipt -> {
            receipts.archive(receipt);
            throw new IllegalStateException("lost acknowledgement");
        }));
        assertTrue(reservations.recover(activityId, orderId, receipts::archive).isEmpty());
        assertFalse(redisTemplate.hasKey(RedisKey.seckillReservation(activityId, orderId)));
        assertFalse(reservations.claim(message));
        assertEquals("1", redisTemplate.opsForValue().get(key));
        assertEquals(ReleaseReason.DISPATCH_UNCONFIRMED, orderService.queryResult(activityId, userId, orderId).getReleaseReason());
        assertNull(orderService.queryResult(activityId, userId + 1, orderId));
    }

    @Test
    void recoveryArchivesExpiredReservationsAndResumesProcessingInBatches() {
        long activity = 21098L;
        long user = 9007199254740993L;
        String stock = RedisKey.seckillStockBucket(activity, 0);
        String due = RedisKey.seckillReservationsDue(activity);
        redisTemplate.opsForValue().set(stock, "4");
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activity), RedisKey.STATUS_ACTIVE);
        var messages = List.of(msg("RECOVERY-EXPIRED-1", activity, user), msg("RECOVERY-EXPIRED-2", activity, user + 1),
                msg("RECOVERY-PROCESSING-1", activity, user + 2), msg("RECOVERY-PROCESSING-2", activity, user + 3));
        for (int index = 0; index < messages.size(); index++) {
            SeckillOrderMessage message = messages.get(index);
            message.setReservationTracked(true);
            assertEquals(0L, reservations.reserve(message)[0]);
            message.setStockBucket(0);
            if (index >= 2) {
                assertTrue(reservations.claim(message));
            }
            redisTemplate.opsForZSet().add(due, message.getOrderId(), -1);
        }

        var result = reservations.resolveBatch(reservations.claimDueBatch(activity, 64));
        assertEquals(2, result.released().size());
        assertEquals(2, result.resumed().size());
        receipts.archiveBatch(result.released());
        receipts.archiveBatch(result.released());
        reservations.markArchivedBatch(activity, result.released());
        orderService.createSeckillOrders(result.resumed());

        for (var receipt : result.released()) {
            assertEquals(ReleaseReason.RESERVATION_EXPIRED, receipts.find(receipt.userId(), activity, receipt.orderId()));
            assertFalse(redisTemplate.hasKey(RedisKey.seckillReservation(activity, receipt.orderId())));
        }
        for (var message : result.resumed()) {
            assertNotNull(orderMapper.findOwned(message.getOrderId(), message.getUserId()));
            assertEquals("COMMITTED", redisTemplate.opsForHash().get(RedisKey.seckillReservation(activity, message.getOrderId()), "state"));
        }
        assertFalse(redisTemplate.hasKey(due));
        assertEquals("2", redisTemplate.opsForValue().get(stock));
    }

    @Test
    void rolledBackOrderCanBeRedeliveredWithItsReservationIntact() {
        long activityId = 2003L;
        SeckillOrderMessage message = msg("ORD-IT-OUTER-ROLLBACK", activityId, 30016L);
        message.setReservationTracked(true);
        String reservation = RedisKey.seckillReservation(activityId, message.getOrderId());
        redisTemplate.opsForValue().set(RedisKey.seckillStockBucket(activityId, 0), "1", Duration.ofMinutes(10));
        redisTemplate.opsForValue().set(RedisKey.seckillStatus(activityId), RedisKey.STATUS_ACTIVE, Duration.ofMinutes(10));
        assertEquals(0L, reservations.reserve(message)[0]);

        transactions.executeWithoutResult(status -> {
            orderService.createSeckillOrder(message);
            orderService.createSeckillOrder(message);
            assertEquals("PROCESSING", redisTemplate.opsForHash().get(reservation, "state"));
            status.setRollbackOnly();
        });

        assertNull(orderMapper.selectById(message.getOrderId()));
        assertEquals("PROCESSING", redisTemplate.opsForHash().get(reservation, "state"));
        orderService.createSeckillOrder(message);
        orderService.createSeckillOrder(message);
        assertNotNull(orderMapper.selectById(message.getOrderId()));
        assertEquals("COMMITTED", redisTemplate.opsForHash().get(reservation, "state"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MALL_ORDER_PAYMENT_MERCHANT_FETCH_WAIT_MS", matches = "64")
    void merchantRecoveryUsesRequestedFetch(@Autowired KafkaListenerEndpointRegistry registry,
                                            @Autowired MeterRegistry meters) {
        var listener = MerchantPostingProbe.listener(registry);
        var active = org.junit.jupiter.api.Assertions.assertInstanceOf(
                org.springframework.kafka.listener.ConcurrentMessageListenerContainer.class, listener);
        var settings = active.getContainerProperties();
        assertTrue(settings.isSyncCommits());
        assertEquals("false", settings.getKafkaConsumerProperties().getProperty("enable.auto.commit"));
        assertEquals("4096", settings.getKafkaConsumerProperties().getProperty("fetch.min.bytes"));
        assertEquals("64", settings.getKafkaConsumerProperties().getProperty("fetch.max.wait.ms"));
        assertEquals(64.0, meters.get("mall.order.payment.merchant.fetch.wait.ms").gauge().value());
    }

    @Test
    void merchantRecoveryAcrossExpiryAndDuplicateDelivery(@Autowired KafkaListenerEndpointRegistry registry,
                                                          @Autowired MeterRegistry meters) throws Exception {
        var listener = MerchantPostingProbe.listener(registry);
        var row = new Delivery(910902L, "posting-recovery");
        var amount = new BigDecimal("12.30");
        var price = new ConfirmedPayment(amount, null);
        var acknowledged = meters.get("mall.order.payment.dispatch").tag("result", "acknowledged").counter();
        double initial = acknowledged.count();
        listener.pause();
        try {
            await().atMost(Duration.ofSeconds(20)).until(listener::isContainerPaused);
            insertBatchPaymentOrder(row, 94902L, amount, amount);
            assertEquals(PostingAction.PUBLISH, channel.captureForDelivery(row.userId(), row.orderId(), price));
            jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW()-INTERVAL 1 HOUR WHERE order_id=?", row.orderId());
            jdbcTemplate.update("UPDATE local_channel_charge SET next_attempt=NOW()-INTERVAL 1 SECOND WHERE order_id=?",
                    row.orderId());
            assertEquals(0, orderMapper.cancelExpired(row.orderId(), row.userId()));
            assertEquals(0, orderMapper.cancel(row.orderId(), row.userId()));
            assertThrows(DataIntegrityViolationException.class, () ->
                    insertBatchPaymentOrder(new Delivery(row.userId(), "posting-duplicate"), 94902L, amount, amount));
            assertEquals(PostingAction.ALREADY_PENDING, channel.captureForDelivery(row.userId(), row.orderId(), price));
            assertTrue(localPayments.republishIfPending(row));
            await().atMost(Duration.ofSeconds(15)).until(() -> acknowledged.count() > initial);
            assertEquals(1, jdbcTemplate.queryForObject("""
                    SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=? AND next_attempt IS NOT NULL
                    """, Integer.class, row.userId(), row.orderId()));
            assertEquals(3, orderMapper.paymentStatus(row.orderId(), row.userId()));
            assertNull(paymentMapper.ledger(row.userId(), row.orderId()));
            listener.resume();
            await().atMost(Duration.ofSeconds(20)).until(() -> orderMapper.paymentStatus(row.orderId(), row.userId()) == 1);
            var commits = meters.get("mall.order.payment.merchant.transaction").timer();
            long beforeReplay = commits.count();
            kafka.send(PaymentCapturedMessage.TOPIC, row.orderId(), new PaymentCapturedMessage(row.userId(), row.orderId()))
                    .get(10, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(15)).until(() -> commits.count() > beforeReplay);
            MerchantPostingProbe.assertPosted(jdbcTemplate, row.userId(), 1);
        } finally {
            listener.resume();
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MALL_ISOLATED_PAYMENT_COMPARISON", matches = "true")
    void merchantBrokerInterruptionKeepsPaymentDurable() throws Exception {
        var row = new Delivery(910903L, "posting-broker");
        var amount = new BigDecimal("12.30");
        var client = org.testcontainers.DockerClientFactory.instance().client();
        String brokerId = KAFKA.getContainerId();
        assertTrue(KAFKA.isRunning());
        try {
            insertBatchPaymentOrder(row, 94904L, amount, amount);
            client.pauseContainerCmd(brokerId).exec();
            try {
                var receipt = orderService.payWithReceipt(row.orderId(), row.userId(), new ConfirmedPayment(amount, null));
                assertEquals("PENDING", receipt.merchantStatus().name());
                assertEquals(3, orderMapper.paymentStatus(row.orderId(), row.userId()));
                assertNotNull(paymentMapper.charge(row.userId(), row.orderId()));
                assertNull(paymentMapper.ledger(row.userId(), row.orderId()));
                assertEquals(1, jdbcTemplate.queryForObject("""
                        SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=? AND next_attempt IS NOT NULL
                        """, Integer.class, row.userId(), row.orderId()));
            } finally {
                client.unpauseContainerCmd(brokerId).exec();
            }
            await().atMost(Duration.ofSeconds(25)).untilAsserted(() ->
                    MerchantPostingProbe.assertPosted(jdbcTemplate, row.userId(), 1));
        } finally {
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void merchantPostingMigrationPreservesExistingRows() throws Exception {
        MerchantSchemaProbe.verify(MYSQL);
    }

    @Test
    void merchantPostingRecoversAcrossShards() throws Exception {
        MerchantSchemaProbe.prepareShards(MYSQL);
        com.mall.order.drill.MerchantShardProbe.verify(MYSQL);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "MALL_ISOLATED_PAYMENT_COMPARISON", matches = "true")
    void merchantPostingThreeArms(@Autowired KafkaListenerEndpointRegistry registry,
                                  @Autowired @Qualifier("merchantPaymentListenerFactory")
                                  ConcurrentKafkaListenerContainerFactory<Object, Object> factory,
                                  @Autowired org.springframework.core.env.Environment environment,
                                  @Autowired MerchantPostingTrace trace, @Autowired MeterRegistry meters) throws Exception {
        new MerchantPostingProbe(jdbcTemplate, orderService, channel, environment, trace, meters).compare(registry, factory);
    }

    @Test
    void concurrentReceiptCapturesWithoutSharedSubmitLockKeepOneChargeAndOnePublish() throws Exception {
        var row = new Delivery(910906L, "posting-it-peer");
        var due = new BigDecimal("12.30");
        var confirmed = new ConfirmedPayment(due, null);
        var start = new java.util.concurrent.CyclicBarrier(2);
        var workers = Executors.newFixedThreadPool(2);
        try {
            insertBatchPaymentOrder(row, 94906L, due, due);
            java.util.concurrent.Callable<LocalPaymentTransactions.PostingAction> attempt = () -> {
                start.await(5, TimeUnit.SECONDS);
                return channel.captureForDelivery(row.userId(), row.orderId(), confirmed);
            };
            var first = workers.submit(attempt);
            var second = workers.submit(attempt);
            var outcomes = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertTrue(outcomes.contains(LocalPaymentTransactions.PostingAction.PUBLISH));
            assertTrue(outcomes.contains(LocalPaymentTransactions.PostingAction.ALREADY_PENDING));
            assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                    () -> channel.captureForDelivery(row.userId(), row.orderId(), new ConfirmedPayment(BigDecimal.ONE, null))).getCode());
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(), assertThrows(BizException.class,
                    () -> channel.captureForDelivery(row.userId(), row.orderId(), ConfirmedPayment.parse("12.31", "NONE"))).getCode());
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), assertThrows(BizException.class,
                    () -> channel.captureForDelivery(row.userId() + 1, row.orderId(), confirmed)).getCode());
            assertEquals(LocalPaymentTransactions.PostingAction.ALREADY_PENDING,
                    channel.captureForDelivery(row.userId(), row.orderId(), confirmed));
            assertEquals(3, orderMapper.paymentStatus(row.orderId(), row.userId()));
            assertEquals(1, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=?",
                    Integer.class, row.userId(), row.orderId()));
            assertEquals(due, paymentMapper.charge(row.userId(), row.orderId()).capturedAmount());
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void versionedCheckoutPostsFromKafkaWithTheDatabaseRetryJobDelayed(
            @Autowired MeterRegistry meters,
            @Autowired com.mall.order.controller.PostingReadController reads) throws Exception {
        var captures = meters.get("mall.order.payment.capture.guarded.committed").counter();
        double previous = captures.count();
        var row = new Delivery(910901L, "posting-it-confirmed");
        var amount = new BigDecimal("12.30");
        var confirmed = new ConfirmedPayment(amount, null);
        try {
            insertBatchPaymentOrder(row, 94901L, amount, amount);
            var receipt = orderService.payWithReceipt(row.orderId(), row.userId(), confirmed);
            assertEquals(previous + 1, captures.count());
            assertEquals("CAPTURED", receipt.paymentStatus());
            assertEquals("PENDING", receipt.merchantStatus().name());
            com.mall.common.context.UserContext.set(row.userId());
            var firstRead = reads.ledger(row.orderId()).toCompletableFuture().get(10, TimeUnit.SECONDS).getData();
            if (firstRead != null) {
                assertEquals(row.orderId(), firstRead.orderId());
                assertEquals(State.PAID, firstRead.state());
                assertEquals(0, amount.compareTo(firstRead.capturedAmount()));
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertEquals(1, orderMapper.paymentStatus(row.orderId(), row.userId()));
                var proof = paymentMapper.confirmation(row.userId(), row.orderId());
                assertNotNull(proof.ledger());
                assertEquals("PAID", proof.ledger().state().name());
                assertEquals(proof.charge().capturedAt(), proof.ledger().paidAt());
                assertEquals(0, jdbcTemplate.queryForObject("""
                        SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=? AND next_attempt IS NOT NULL
                        """, Integer.class, row.userId(), row.orderId()));
            });
            var confirmedRead = reads.ledger(row.orderId()).toCompletableFuture().get(10, TimeUnit.SECONDS).getData();
            assertEquals(State.PAID, confirmedRead.state());
            var view = (com.mall.order.domain.dto.CheckoutOrderView) reads.checkout(row.orderId())
                    .toCompletableFuture().get(10, TimeUnit.SECONDS).getData();
            assertEquals(row.orderId(), view.getOrderId());
            assertEquals(row.userId(), view.getUserId());
            assertEquals(1, view.getStatus());
            assertEquals(confirmedRead, view.getPayment());
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(), assertThrows(BizException.class,
                    () -> localPayments.checkoutView(row.orderId(), row.userId() + 1)).getCode());
            assertEquals(0, amount.compareTo(confirmedRead.capturedAmount()));
            assertEquals("PAID", orderService.payWithReceipt(row.orderId(), row.userId(), confirmed).merchantStatus().name());
            assertEquals(1, jdbcTemplate.queryForObject("""
                    SELECT COUNT(*) FROM order_payment_ledger WHERE user_id=? AND order_id=?
                    """, Integer.class, row.userId(), row.orderId()));
        } finally {
            com.mall.common.context.UserContext.clear();
            jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void payConfirmedSucceedsForNoCouponAndCouponAndRejectsMismatchAndRefundedCounterexample() {
        var noCoupon = new Delivery(910061L, "pay-confirmed-none");
        var withCoupon = new Delivery(910062L, "pay-confirmed-coupon");
        var refunded = new Delivery(910063L, "pay-confirmed-refunded");
        var missingPayAmount = new Delivery(910067L, "pay-confirmed-coupon-null-pay");
        var total = new BigDecimal("19.99");
        var discounted = new BigDecimal("12.30");
        try {
            insertBatchPaymentOrder(noCoupon, 94321L, total, null);
            insertBatchPaymentOrder(withCoupon, 94322L, total, discounted);
            jdbcTemplate.update("UPDATE seckill_order SET coupon_id = 501, discount_amount = 7.69 WHERE order_id = ? AND user_id = ?",
                    withCoupon.orderId(), withCoupon.userId());
            insertBatchPaymentOrder(refunded, 94323L, total, total);
            insertBatchPaymentOrder(missingPayAmount, 94327L, total, null);
            jdbcTemplate.update("UPDATE seckill_order SET coupon_id = 501 WHERE order_id = ? AND user_id = ?",
                    missingPayAmount.orderId(), missingPayAmount.userId());

            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            missingPayAmount.orderId(), missingPayAmount.userId(),
                            new ConfirmedPayment(total, 501L))).getCode());
            assertNull(paymentMapper.charge(missingPayAmount.userId(), missingPayAmount.orderId()));

            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            noCoupon.orderId(), noCoupon.userId(), new ConfirmedPayment(discounted, null))).getCode());
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            noCoupon.orderId(), noCoupon.userId(), new ConfirmedPayment(total, 501L))).getCode());
            assertNull(paymentMapper.charge(noCoupon.userId(), noCoupon.orderId()));

            localPayments.payConfirmed(noCoupon.orderId(), noCoupon.userId(), new ConfirmedPayment(total, null));
            localPayments.payConfirmed(noCoupon.orderId(), noCoupon.userId(), new ConfirmedPayment(total, null));
            assertEquals(1, orderMapper.findOwned(noCoupon.orderId(), noCoupon.userId()).getStatus());
            assertEquals(1, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE user_id=? AND order_id=?",
                    Integer.class, noCoupon.userId(), noCoupon.orderId()));
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            noCoupon.orderId(), noCoupon.userId(), new ConfirmedPayment(discounted, null))).getCode());

            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            withCoupon.orderId(), withCoupon.userId(), new ConfirmedPayment(discounted, null))).getCode());
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            withCoupon.orderId(), withCoupon.userId(), new ConfirmedPayment(total, 501L))).getCode());
            localPayments.payConfirmed(withCoupon.orderId(), withCoupon.userId(), new ConfirmedPayment(discounted, 501L));
            assertEquals(1, orderMapper.findOwned(withCoupon.orderId(), withCoupon.userId()).getStatus());
            assertEquals(501L, orderMapper.findOwned(withCoupon.orderId(), withCoupon.userId()).getCouponId());

            assertEquals(1, paymentMapper.capture(refunded.userId(), refunded.orderId(), total));
            assertEquals(1, paymentMapper.refund(refunded.userId(), refunded.orderId()));
            assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                    assertThrows(BizException.class, () -> localPayments.payConfirmed(
                            refunded.orderId(), refunded.userId(), new ConfirmedPayment(total, null))).getCode());
            assertEquals(2, orderMapper.findOwned(refunded.orderId(), refunded.userId()).getStatus());
            assertEquals(State.REFUNDED, paymentMapper.ledger(refunded.userId(), refunded.orderId()).state());
        } finally {
            for (Delivery row : List.of(noCoupon, withCoupon, refunded, missingPayAmount)) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
                deleteBatchPaymentOrders(row);
            }
        }
    }

    @Test
    void guardedCaptureRechecksDatabaseTimeAfterWaitingForTheOrderLock(@Autowired MeterRegistry meters) throws Exception {
        var row = new Delivery(910982L, "guarded-deadline-race");
        var price = new BigDecimal("12.30");
        var counter = meters.get("mall.order.payment.capture.guarded.rechecked").counter();
        double previous = counter.count();
        var worker = Executors.newSingleThreadExecutor();
        try {
            insertBatchPaymentOrder(row, 94982L, price, price);
            jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW()-INTERVAL 892 SECOND WHERE order_id=?", row.orderId());
            var future = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(row.orderId(), row.userId()));
                var pending = worker.submit(() -> orderService.payWithReceipt(
                        row.orderId(), row.userId(), new ConfirmedPayment(price, null)));
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> Integer.valueOf(1).equals(jdbcTemplate.queryForObject("""
                                SELECT COUNT(*) FROM information_schema.processlist
                                WHERE id <> CONNECTION_ID() AND command = 'Query'
                                  AND info LIKE '%UPDATE seckill_order SET status=3%'
                                  AND info LIKE ?
                                """, Integer.class, "%" + row.orderId() + "%")));
                await().pollInSameThread().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(12))
                        .until(() -> !beforePaymentDeadline(row));
                return pending;
            });
            assertNotNull(future);
            var failure = assertThrows(ExecutionException.class, () -> future.get(10, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof BizException biz && biz.getCode() == ResultCode.ORDER_STATUS_INVALID.getCode());
            assertEquals(previous + 1, counter.count());
            assertNull(paymentMapper.charge(row.userId(), row.orderId()));
            assertNull(paymentMapper.ledger(row.userId(), row.orderId()));
            assertEquals(0, orderMapper.paymentStatus(row.orderId(), row.userId()));
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void guardedCaptureRejectsExistingChargeConflictAndKeepsOriginalEvidence() {
        var row = new Delivery(910983L, "guarded-charge-conflict");
        var price = new BigDecimal("12.30");
        var other = new BigDecimal("9.60");
        try {
            insertBatchPaymentOrder(row, 94983L, price, price);
            assertEquals(1, paymentMapper.capture(row.userId(), row.orderId(), other));
            var failure = assertThrows(BizException.class, () -> orderService.payWithReceipt(
                    row.orderId(), row.userId(), new ConfirmedPayment(price, null)));
            assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(), failure.getCode());
            assertEquals(0, orderMapper.paymentStatus(row.orderId(), row.userId()));
            assertEquals(0, other.compareTo(paymentMapper.charge(row.userId(), row.orderId()).capturedAmount()));
            assertNull(paymentMapper.ledger(row.userId(), row.orderId()));
        } finally {
            deleteBatchPaymentOrders(row);
        }
    }

    @Test
    void mixedOutboxAcknowledgmentsRejectAliasesSkipBusyRowsAndPreserveUnsentEvents() throws Exception {
        var first = new Delivery(945101L, "ack-A");
        var second = new Delivery(945102L, "ack-B");
        var pool = Executors.newSingleThreadExecutor();
        try {
            transactions.executeWithoutResult(tx -> {
                tx.setRollbackOnly();
                insertBatchPaymentOrder(first, 94511, BigDecimal.TEN, BigDecimal.TEN);
                insertBatchPaymentOrder(second, 94512, BigDecimal.TEN, BigDecimal.TEN);
                jdbcTemplate.update("UPDATE seckill_order SET event_flags=3 WHERE order_id=?", first.orderId());
                jdbcTemplate.update("UPDATE seckill_order SET event_flags=5 WHERE order_id=?", second.orderId());
                var targets = List.of(new SeckillOrderMapper.EventAck(first.orderId(), first.userId(), 1),
                        new SeckillOrderMapper.EventAck(second.orderId(), second.userId(), 5));
                var other = List.of(new SeckillOrderMapper.EventAck("ack-a", first.userId(), 2),
                        new SeckillOrderMapper.EventAck(second.orderId(), first.userId(), 5));
                assertTrue(orderMapper.lockPendingEventOwners(other).isEmpty());
                assertEquals(0, orderMapper.acknowledgeEventMasks(other));
                var rows = orderMapper.lockPendingEventOwners(targets);
                assertEquals(2, rows.size());
                assertEquals(3, rows.get(0).getEventFlags());
                assertEquals(5, rows.get(1).getEventFlags());
                var future = pool.submit(() -> transactions.execute(inner -> orderMapper.lockPendingEventOwners(targets)));
                try {
                    assertTrue(future.get(5, TimeUnit.SECONDS).isEmpty());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                } catch (ExecutionException | java.util.concurrent.TimeoutException failure) {
                    throw new IllegalStateException(failure);
                }
                assertEquals(2, orderMapper.acknowledgeEventMasks(targets));
                assertEquals(2, orderMapper.findOwned(first.orderId(), first.userId()).getEventFlags());
                assertEquals(0, orderMapper.findOwned(second.orderId(), second.userId()).getEventFlags());
                var stillPending = orderMapper.lockPendingEventOwners(targets);
                assertEquals(1, stillPending.size());
                assertEquals(first.orderId(), stillPending.get(0).getOrderId());
                assertEquals(2, stillPending.get(0).getEventFlags());
            });
            assertNull(orderMapper.findOwned(first.orderId(), first.userId()));
            assertNull(orderMapper.findOwned(second.orderId(), second.userId()));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void outboxCreatedAckReuseAfterMysqlSkipLockedPreservesConcurrentPaidEvent(
            @Autowired OrderEventRelay scheduled) throws Exception {
        synchronized (scheduled) {
            exerciseSkippedCreation(new Delivery(945201L, "outbox-reuse-skip"), 94581L, false);
        }
    }

    @Test
    void outboxCreatedAckProcessLossReplaysSafelyWithoutDuplicateDatabaseUpdate(
            @Autowired OrderEventRelay scheduled) throws Exception {
        synchronized (scheduled) {
            exerciseSkippedCreation(new Delivery(945202L, "outbox-reuse-restart"), 94582L, true);
        }
    }

    private void exerciseSkippedCreation(Delivery row, long activityId, boolean restart) throws Exception {
        var sent = new CopyOnWriteArrayList<String>();
        var failPaid = new AtomicBoolean();
        var broker = recordingOutboxKafka(sent, failPaid);
        var mapper = scopedOutboxMapper(Set.of(row.orderId()));
        String created = CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED + ":" + activityId;
        var first = new SimpleMeterRegistry();
        var second = new SimpleMeterRegistry();
        try {
            insertPendingCreatedOrder(row, activityId, BigDecimal.TEN);
            var relay = createOutboxRelay(mapper, broker, first);
            try {
                assertEquals(1.0, first.get("mall.order.outbox.created.reuse.enabled").gauge().value());
                publishWhileOrderLocked(relay, row);
                assertEquals(List.of(created), sent);
                assertEquals(1, orderMapper.findOwned(row.orderId(), row.userId()).getEventFlags());
                assertCreatedCounts(first, 1, 1, 0, 0);
                if (restart) {
                    relay.destroy();
                    relay = createOutboxRelay(mapper, broker, second);
                    relay.publishPending();
                    assertEquals(List.of(created, created), sent);
                    assertCreatedCounts(second, 1, 0, 0, 1);
                    assertNull(paymentMapper.charge(row.userId(), row.orderId()));
                    assertNull(paymentMapper.ledger(row.userId(), row.orderId()));
                } else {
                    assertEquals(1, orderMapper.pay(row.orderId(), row.userId()));
                    assertEquals(3, orderMapper.findOwned(row.orderId(), row.userId()).getEventFlags());
                    failPaid.set(true);
                    relay.publishPending();
                    assertEquals(2, orderMapper.findOwned(row.orderId(), row.userId()).getEventFlags());
                    assertEquals(List.of(created), sent);
                    assertCreatedCounts(first, 1, 1, 1, 1);
                    failPaid.set(false);
                    relay.publishPending();
                    assertEquals(List.of(created, CommonConstant.MQ_TOPIC_ORDER_PAID + ":" + row.orderId()), sent);
                }
                relay.publishPending();
                var cleared = orderMapper.findOwned(row.orderId(), row.userId());
                assertEquals(0, cleared.getEventFlags());
                assertEquals(restart ? 0 : 1, cleared.getStatus());
                assertEquals(0, orderMapper.acknowledgeEvents(1, List.of(cleared)));
                assertEquals(2, sent.size());
                assertCreatedCounts(restart ? second : first, 1, restart ? 0 : 1, restart ? 0 : 1, 1);
            } finally {
                relay.destroy();
            }
        } finally {
            first.close();
            second.close();
            broker.destroy();
            deleteBatchPaymentOrders(row);
        }
    }

    private void publishWhileOrderLocked(OrderEventRelay relay, Delivery row) throws Exception {
        try (var holder = java.sql.DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword())) {
            holder.setAutoCommit(false);
            try (var query = holder.prepareStatement(
                    "SELECT event_flags FROM seckill_order WHERE order_id=? AND user_id=? FOR UPDATE")) {
                query.setString(1, row.orderId());
                query.setLong(2, row.userId());
                try (var result = query.executeQuery()) {
                    assertTrue(result.next());
                    assertEquals(1, result.getInt(1));
                }
                relay.publishPending();
            } finally {
                holder.rollback();
            }
        }
    }

    private static void assertCreatedCounts(MeterRegistry meters, int sent, int skipped, int reused, int acked) {
        assertEquals((double) sent, meters.get("mall.order.outbox.created.sent").functionCounter().count());
        assertEquals((double) skipped, meters.get("mall.order.outbox.created.skipped").functionCounter().count());
        assertEquals((double) reused, meters.get("mall.order.outbox.created.reused").functionCounter().count());
        assertEquals((double) acked, meters.get("mall.order.outbox.created.acked").functionCounter().count());
    }

    private void insertPendingCreatedOrder(Delivery order, long activityId, BigDecimal amount) {
        insertBatchPaymentOrder(order, activityId, amount, amount);
        jdbcTemplate.update(
                "UPDATE seckill_order SET event_flags = 1, quantity = 1, stock_bucket = ? WHERE user_id = ? AND order_id = ?",
                SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET, order.userId(), order.orderId());
    }

    private KafkaTemplate<String, Object> recordingOutboxKafka(List<String> sent, AtomicBoolean failPaid) {
        return new KafkaTemplate<>(kafka.getProducerFactory()) {
            @Override
            public CompletableFuture<SendResult<String, Object>> send(String topic, String key, Object data) {
                if (failPaid.get() && CommonConstant.MQ_TOPIC_ORDER_PAID.equals(topic)) {
                    return CompletableFuture.failedFuture(new IllegalStateException("paid send retry"));
                }
                return super.send(topic, key, data).whenComplete((result, error) -> {
                    if (error == null) {
                        sent.add(topic + ":" + key);
                    }
                });
            }
        };
    }

    private OrderEventRelay createOutboxRelay(SeckillOrderMapper mapper, KafkaTemplate<String, Object> broker,
                                              MeterRegistry registry) {
        var relay = new OrderEventRelay(mapper, broker, transactions, 512, 32);
        var env = new MockEnvironment().withProperty("mall.order.outbox-reuse-created-ack", "true");
        ReflectionTestUtils.invokeMethod(relay, "configureAcknowledgments", env);
        ReflectionTestUtils.invokeMethod(relay, "bindMeters", registry);
        return relay;
    }

    private SeckillOrderMapper scopedOutboxMapper(Set<String> orderIds) {
        return (SeckillOrderMapper) Proxy.newProxyInstance(
                SeckillOrderMapper.class.getClassLoader(),
                new Class<?>[]{SeckillOrderMapper.class},
                (proxy, method, args) -> {
                    try {
                        Object result = method.invoke(orderMapper, args);
                        if (("pendingEventWindow".equals(method.getName()) || "pendingEvents".equals(method.getName()))
                                && result instanceof List<?> rows) {
                            return rows.stream()
                                    .filter(SeckillOrder.class::isInstance)
                                    .map(SeckillOrder.class::cast)
                                    .filter(row -> orderIds.contains(row.getOrderId()))
                                    .toList();
                        }
                        return result;
                    } catch (InvocationTargetException error) {
                        throw error.getCause();
                    }
                });
    }

    @Test
    void guardedCouponUpdateObservesConcurrentChargeAndRefusesAWrongOwnerAndExpiredOrder() throws Exception {
        var order = new Delivery(910457L, "guarded-bind-existing-charge");
        var accepted = new Delivery(910458L, "guarded-bind-open");
        var total = new BigDecimal("100.00");
        var discount = new BigDecimal("10.00");
        var price = total.subtract(discount);
        var worker = Executors.newSingleThreadExecutor();
        try {
            insertBatchPaymentOrder(order, 94727L, total, total);
            var blocked = new SeckillOrderMapper.BatchCouponBind(order.orderId(), order.userId(), 811L, discount, price);
            var future = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(order.orderId(), order.userId()));
                var result = worker.submit(() -> transactions.execute(inner -> {
                    assertNotNull(orderMapper.lockConfirmedOrder(order.orderId(), order.userId()));
                    return orderMapper.applyCouponIfUncharged(blocked);
                }));
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(order));
                assertEquals(1, paymentMapper.capture(order.userId(), order.orderId(), total));
                return result;
            });
            assertNotNull(future);
            assertEquals(0, future.get(10, TimeUnit.SECONDS));
            assertNull(orderMapper.findOwned(order.orderId(), order.userId()).getCouponId());
            assertEquals(total, paymentMapper.charge(order.userId(), order.orderId()).capturedAmount());
            insertBatchPaymentOrder(accepted, 94728L, total, total);
            var eligible = new SeckillOrderMapper.BatchCouponBind(accepted.orderId(), accepted.userId(), 812L, discount, price);
            transactions.executeWithoutResult(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(accepted.orderId(), accepted.userId()));
                assertEquals(0, orderMapper.applyCouponIfUncharged(new SeckillOrderMapper.BatchCouponBind(
                        accepted.orderId(), order.userId(), 812L, discount, price)));
                jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW()-INTERVAL 15 MINUTE WHERE order_id=?", accepted.orderId());
                assertEquals(0, orderMapper.applyCouponIfUncharged(eligible));
                jdbcTemplate.update("UPDATE seckill_order SET create_time=NOW() WHERE order_id=?", accepted.orderId());
                assertEquals(1, orderMapper.applyCouponIfUncharged(eligible));
                assertEquals(0, orderMapper.applyCouponIfUncharged(eligible));
            });
            assertEquals(price, orderMapper.findOwned(accepted.orderId(), accepted.userId()).getPayAmount());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            deleteBatchPaymentOrders(order, accepted);
        }
    }

    @Test
    void payConfirmedAndApplyCouponSerializeOnOrderLockAgainstPriceChangeChargeAndDeadline() throws Exception {
        var priceRaced = new Delivery(910064L, "pay-confirmed-price-race");
        var deadlineRaced = new Delivery(910065L, "pay-confirmed-deadline-race");
        var couponRaced = new Delivery(910066L, "apply-coupon-charge-race");
        var total = new BigDecimal("100.00");
        var discounted = new BigDecimal("90.00");
        var worker = Executors.newSingleThreadExecutor();
        try {
            insertBatchPaymentOrder(priceRaced, 94324L, total, total);
            var priceFuture = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(priceRaced.orderId(), priceRaced.userId()));
                var pending = worker.submit(() -> {
                    localPayments.payConfirmed(priceRaced.orderId(), priceRaced.userId(), new ConfirmedPayment(total, null));
                    return null;
                });
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(priceRaced));
                assertEquals(1, orderMapper.applyCoupon(priceRaced.orderId(), priceRaced.userId(),
                        701L, new BigDecimal("10.00"), discounted));
                return pending;
            });
            assertNotNull(priceFuture);
            var priceFailure = assertThrows(ExecutionException.class, () -> priceFuture.get(10, TimeUnit.SECONDS));
            assertTrue(priceFailure.getCause() instanceof BizException biz
                    && biz.getCode() == ResultCode.ORDER_AMOUNT_MISMATCH.getCode());
            assertNull(paymentMapper.charge(priceRaced.userId(), priceRaced.orderId()));

            insertBatchPaymentOrder(deadlineRaced, 94325L, total, total);
            jdbcTemplate.update("UPDATE seckill_order SET create_time = NOW() - INTERVAL 892 SECOND WHERE order_id = ?",
                    deadlineRaced.orderId());
            var deadlineFuture = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(deadlineRaced.orderId(), deadlineRaced.userId()));
                var pending = worker.submit(() -> {
                    localPayments.payConfirmed(deadlineRaced.orderId(), deadlineRaced.userId(), new ConfirmedPayment(total, null));
                    return null;
                });
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(deadlineRaced));
                await().pollInSameThread().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(12))
                        .until(() -> !beforePaymentDeadline(deadlineRaced));
                return pending;
            });
            assertNotNull(deadlineFuture);
            var deadlineFailure = assertThrows(ExecutionException.class, () -> deadlineFuture.get(10, TimeUnit.SECONDS));
            assertTrue(deadlineFailure.getCause() instanceof BizException biz
                    && biz.getCode() == ResultCode.ORDER_STATUS_INVALID.getCode());
            assertNull(paymentMapper.charge(deadlineRaced.userId(), deadlineRaced.orderId()));

            insertBatchPaymentOrder(couponRaced, 94326L, total, total);
            var couponClient = org.mockito.Mockito.mock(com.mall.order.feign.CouponFeignClient.class);
            var lockResult = new com.mall.common.message.CouponLockResult();
            lockResult.setUserCouponId(801L);
            lockResult.setType(com.mall.common.pricing.CouponPricing.TYPE_DISCOUNT);
            lockResult.setDiscountValue(new BigDecimal("0.90"));
            lockResult.setThreshold(BigDecimal.ZERO);
            lockResult.setTarget(com.mall.common.pricing.CouponPricing.TARGET_ALL);
            lockResult.setDiscountAmount(new BigDecimal("10.00"));
            lockResult.setPayAmount(discounted);
            org.mockito.Mockito.when(couponClient.lockCoupon(org.mockito.ArgumentMatchers.any()))
                    .thenReturn(com.mall.common.R.ok(lockResult));
            var isolatedOrders = new com.mall.order.service.impl.OrderServiceImpl(
                    orderMapper,
                    redisTemplate,
                    org.mockito.Mockito.mock(com.mall.common.util.LuaScriptExecutor.class),
                    transactions,
                    org.mockito.Mockito.mock(com.mall.order.service.OrderCommitMetrics.class),
                    couponClient,
                    reservations,
                    receipts,
                    admissions,
                    localPayments,
                    durableReceipts,
                    kafka);
            var couponFuture = transactions.execute(tx -> {
                assertNotNull(orderMapper.lockConfirmedOrder(couponRaced.orderId(), couponRaced.userId()));
                var pending = worker.submit(() -> isolatedOrders.applyCoupon(
                        couponRaced.orderId(), couponRaced.userId(), 801L));
                await().pollInSameThread().pollInterval(Duration.ofMillis(25)).atMost(Duration.ofSeconds(5))
                        .until(() -> waitingForSingleOrderLock(couponRaced));
                assertEquals(1, paymentMapper.capture(couponRaced.userId(), couponRaced.orderId(), total));
                return pending;
            });
            assertNotNull(couponFuture);
            var couponFailure = assertThrows(ExecutionException.class, () -> couponFuture.get(10, TimeUnit.SECONDS));
            assertTrue(couponFailure.getCause() instanceof BizException biz
                    && biz.getCode() == ResultCode.ORDER_STATUS_INVALID.getCode());
            var after = orderMapper.findOwned(couponRaced.orderId(), couponRaced.userId());
            assertNull(after.getCouponId());
            assertEquals(0, total.compareTo(after.getPayAmount()));
            org.mockito.Mockito.verify(couponClient).unlockCoupon(org.mockito.ArgumentMatchers.any());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            for (Delivery row : List.of(priceRaced, deadlineRaced, couponRaced)) {
                jdbcTemplate.update("DELETE FROM order_payment_ledger WHERE user_id=? AND order_id=?", row.userId(), row.orderId());
                deleteBatchPaymentOrders(row);
            }
        }
    }

    @Test
    void everydayCheckoutBatchedAndEightShardRoutingReconcileInMysql(@Autowired javax.sql.DataSource dataSource) throws Exception {
        com.mall.order.service.impl.OrderShardCheckoutMysqlFixture.verifyBatchedAndEightShardCheckout(
                MYSQL.getHost(), MYSQL.getMappedPort(3306), MYSQL.getPassword(), dataSource);
    }

    @Test
    void partitionedKafkaDurableOrderBatchAndMisroutedQuarantineInMysqlAndRedis(
            @Autowired KafkaDurableReservationStore store,
            @Autowired InternalServiceKey secret) {
        com.mall.order.service.PartitionedDurableOrderMysqlFixture.verifyEightLaneBatchAndQuarantine(
                orderMapper, durableReceipts, receipts, store, transactions, secret, jdbcTemplate, redisTemplate);
    }

    private SeckillOrderMessage msg(String orderId, long activityId, long userId) {
        SeckillOrderMessage m = new SeckillOrderMessage();
        m.setOrderId(orderId);
        m.setActivityId(activityId);
        m.setUserId(userId);
        m.setProductCode("SKU-2026-001");
        m.setProductName("Phone");
        m.setSeckillPrice(new BigDecimal("5999.00"));
        m.setQuantity(1);
        m.setStockBucket(0);
        m.setCreateTime(jdbcTemplate.queryForObject("SELECT NOW()", LocalDateTime.class));
        return m;
    }
}
