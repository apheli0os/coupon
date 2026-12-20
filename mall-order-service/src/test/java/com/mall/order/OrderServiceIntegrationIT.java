package com.mall.order;

import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.order.domain.dto.OrderListItem;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.common.seckill.ReleaseReason;
import com.mall.order.service.OrderListService;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.domain.dto.LocalPayment.Event;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.service.OrderSnapshotWriter;
import com.mall.order.service.OrderService;
import com.mall.order.service.SeckillOrderBatchFailure;
import com.mysql.cj.jdbc.MysqlDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = OrderServiceApplication.class)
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
        registry.add("mall.order.payment.combined-capture", () -> "true");
        registry.add("mall.local-payments.retry-ms", () -> "3600000");
        registry.add("spring.cloud.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.discovery.enabled", () -> "false");
        registry.add("spring.cloud.nacos.config.enabled", () -> "false");
        registry.add("spring.task.scheduling.enabled", () -> "false");
        registry.add("mall.order.reservation-scan-initial-ms", () -> "3600000");
        registry.add("mall.kafka.topic.partitions", () -> "1");
        registry.add("spring.kafka.listener.concurrency", () -> "1");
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
    private LocalPaymentMapper paymentMapper;

    @Autowired
    private LocalPaymentTransactions channel;

    @Autowired
    private KafkaTemplate<String, Object> kafka;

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
    void conditionalCaptureAcceptsOneDiscountedChargeAndRejectsExpiredOrders() {
        long user = 910051L;
        String id = "capture-valid";
        String stale = "capture-expired";
        jdbcTemplate.update("""
                INSERT INTO seckill_order(order_id,user_id,activity_id,seckill_price,total_amount,pay_amount,status,create_time)
                VALUES (?, ?, 94310, 17, 17, 14.35, 0, NOW()),
                       (?, ?, 94311, 17, 17, 14.35, 0, NOW() - INTERVAL 16 MINUTE)
                """, id, user, stale, user);
        try {
            assertThrows(BizException.class, () -> channel.capture(user, stale, null));
            assertNull(paymentMapper.charge(user, stale));
            channel.capture(user, id, null);
            var charge = paymentMapper.charge(user, id);
            assertEquals(new BigDecimal("14.35"), charge.capturedAmount());
            assertNull(paymentMapper.ledger(user, id));
            jdbcTemplate.update("UPDATE seckill_order SET create_time = NOW() - INTERVAL 16 MINUTE WHERE order_id = ?", id);
            channel.capture(user, id, null);
            assertEquals(charge, paymentMapper.charge(user, id));
        } finally {
            jdbcTemplate.update("DELETE FROM local_channel_charge WHERE user_id=? AND order_id IN (?,?)", user, id, stale);
            jdbcTemplate.update("DELETE FROM seckill_order WHERE user_id=? AND order_id IN (?,?)", user, id, stale);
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
            assertEquals(State.PAID, channel.apply(user, orderId, Event.CAPTURE, price).state());
            assertEquals(State.PAID, channel.apply(user, orderId, Event.CAPTURE, price).state());
            channel.requestRefund(user, orderId);
            channel.refundAtChannel(user, orderId, null);
            assertEquals("PENDING_REFUND", localPayments.statement(user, "", 1).records().get(0).result());
            assertEquals(State.REFUNDED, localPayments.deliver(user, orderId).state());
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
