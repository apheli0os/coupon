package com.mall.order.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.State;
import com.mall.order.domain.dto.PaymentReceipt;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPaymentTransactions.ConfirmedCapture;
import com.mall.order.service.LocalPaymentTransactions.PostingAction;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderCommitMetrics;
import com.mall.order.service.OrderShardRouting;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.h2.Driver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.TransactionTemplate;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderShardedOptimizationTest {

    private static final BigDecimal TOTAL = new BigDecimal("80.00");
    private static final BigDecimal DISCOUNT = new BigDecimal("10.00");
    private static final BigDecimal PAY = new BigDecimal("70.00");

    public static final class RecordingH2Driver implements java.sql.Driver {
        private static final Driver DELEGATE = Driver.load();
        private static final Map<String, List<String>> LOGS = new ConcurrentHashMap<>();

        static void clear(String url) {
            LOGS.computeIfAbsent(url, ignored -> new CopyOnWriteArrayList<>()).clear();
        }

        static List<String> statements(String url) {
            return List.copyOf(LOGS.getOrDefault(url, List.of()));
        }

        static void remove(String url) {
            LOGS.remove(url);
        }

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            Connection real = DELEGATE.connect(url, info);
            if (real == null) {
                return null;
            }
            List<String> sink = LOGS.computeIfAbsent(url, ignored -> new CopyOnWriteArrayList<>());
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                                && args[0] instanceof String sql) {
                            String rewritten = rewriteForH2(sql);
                            sink.add(rewritten);
                            Object[] updated = args.clone();
                            updated[0] = rewritten;
                            try {
                                return method.invoke(real, updated);
                            } catch (InvocationTargetException wrapped) {
                                throw wrapped.getTargetException();
                            }
                        }
                        try {
                            return method.invoke(real, args);
                        } catch (InvocationTargetException wrapped) {
                            throw wrapped.getTargetException();
                        }
                    });
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith("jdbc:h2:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
            return DELEGATE.getPropertyInfo(url, info);
        }

        @Override
        public int getMajorVersion() {
            return DELEGATE.getMajorVersion();
        }

        @Override
        public int getMinorVersion() {
            return DELEGATE.getMinorVersion();
        }

        @Override
        public boolean jdbcCompliant() {
            return DELEGATE.jdbcCompliant();
        }

        @Override
        public Logger getParentLogger() {
            return Logger.getLogger(RecordingH2Driver.class.getName());
        }

        private static String rewriteForH2(String sql) {
            return sql
                    .replace("DATE_SUB(NOW(), INTERVAL 15 MINUTE)", "DATEADD('MINUTE',-15,NOW())")
                    .replace(" FORCE INDEX (PRIMARY)", "")
                    .replace("(event_flags & ?)", "BITAND(event_flags, CAST(? AS INTEGER))")
                    .replace(" AS BINARY)", " AS VARBINARY)")
                    .replace("NOW(6) + INTERVAL 5 SECOND", "DATEADD('SECOND',5,NOW(6))")
                    .replace("NOW(6) + INTERVAL 30 SECOND", "DATEADD('SECOND',30,NOW(6))");
        }
    }

    private HikariDataSource ds0;
    private HikariDataSource ds1;
    private String url0;
    private String url1;
    private ShardingSphereDataSource shardedDataSource;
    private JdbcTemplate jdbc0;
    private JdbcTemplate jdbc1;
    private SimpleMeterRegistry meters;
    private DataSourceTransactionManager txManager;
    private TransactionTemplate txTemplate;
    private SeckillOrderMapper orders;
    private LocalPaymentMapper payments;

    @BeforeEach
    void setup() throws Exception {
        String id = UUID.randomUUID().toString().replace("-", "");
        url0 = "jdbc:h2:mem:order_shard_" + id + "_0;MODE=MySQL;DATABASE_TO_UPPER=false;LOCK_TIMEOUT=5000";
        url1 = "jdbc:h2:mem:order_shard_" + id + "_1;MODE=MySQL;DATABASE_TO_UPPER=false;LOCK_TIMEOUT=5000";
        ds0 = h2Pool(url0);
        ds1 = h2Pool(url1);
        jdbc0 = new JdbcTemplate(ds0);
        jdbc1 = new JdbcTemplate(ds1);
        createSchema(jdbc0);
        createSchema(jdbc1);
        String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
        byte[] rules = yaml.substring(yaml.indexOf("rules:")).getBytes(StandardCharsets.UTF_8);
        shardedDataSource = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory
                .createDataSource(Map.of("ds0", ds0, "ds1", ds1), rules);
        meters = new SimpleMeterRegistry();
        txManager = new DataSourceTransactionManager(shardedDataSource);
        txTemplate = new TransactionTemplate(txManager);
        var cfg = new MybatisConfiguration(
                new Environment("order-sharding", new SpringManagedTransactionFactory(), shardedDataSource));
        cfg.setMapUnderscoreToCamelCase(true);
        cfg.addMapper(SeckillOrderMapper.class);
        cfg.addMapper(LocalPaymentMapper.class);
        var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(cfg));
        orders = session.getMapper(SeckillOrderMapper.class);
        payments = session.getMapper(LocalPaymentMapper.class);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (shardedDataSource != null) {
            shardedDataSource.close();
        }
        if (ds0 != null) {
            ds0.close();
        }
        if (ds1 != null) {
            ds1.close();
        }
        if (url0 != null) {
            RecordingH2Driver.remove(url0);
        }
        if (url1 != null) {
            RecordingH2Driver.remove(url1);
        }
        if (meters != null) {
            meters.close();
        }
    }

    private static HikariDataSource h2Pool(String jdbcUrl) {
        var cfg = new HikariConfig();
        cfg.setDriverClassName(RecordingH2Driver.class.getName());
        cfg.setJdbcUrl(jdbcUrl);
        cfg.setUsername("sa");
        cfg.setMinimumIdle(1);
        cfg.setMaximumPoolSize(6);
        return new HikariDataSource(cfg);
    }

    private static void createSchema(JdbcTemplate jdbc) {
        for (int table = 0; table < 4; table++) {
            jdbc.execute("""
                    CREATE TABLE seckill_order_%d(
                        order_id VARCHAR(64) PRIMARY KEY,
                        user_id BIGINT NOT NULL,
                        activity_id BIGINT,
                        product_code VARCHAR(64),
                        merchant_id BIGINT,
                        product_name VARCHAR(128),
                        seckill_price DECIMAL(12,2),
                        quantity INT DEFAULT 1,
                        total_amount DECIMAL(12,2),
                        coupon_id BIGINT,
                        discount_amount DECIMAL(12,2) DEFAULT 0.00,
                        pay_amount DECIMAL(12,2),
                        stock_bucket INT DEFAULT -2,
                        status INT DEFAULT 0,
                        stock_restored INT DEFAULT 0,
                        event_flags INT DEFAULT 1,
                        create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        pay_time TIMESTAMP,
                        active_flag INT GENERATED ALWAYS AS (CASE WHEN status IN (0,1,3) THEN 1 ELSE NULL END)
                    )
                    """.formatted(table));
        }
        jdbc.execute("""
                CREATE TABLE local_channel_charge(
                    user_id BIGINT,
                    order_id VARCHAR(64),
                    captured_amount DECIMAL(12,2),
                    captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    refunded_at TIMESTAMP,
                    next_attempt TIMESTAMP,
                    PRIMARY KEY(user_id, order_id)
                )
                """);
        jdbc.execute("""
                CREATE TABLE order_payment_ledger(
                    user_id BIGINT,
                    order_id VARCHAR(64),
                    captured_amount DECIMAL(12,2),
                    paid_at TIMESTAMP,
                    refunded_amount DECIMAL(12,2) DEFAULT 0,
                    refunded_at TIMESTAMP,
                    state VARCHAR(32),
                    reason VARCHAR(32),
                    refund_notify_at TIMESTAMP,
                    PRIMARY KEY(user_id, order_id)
                )
                """);
    }

    private MockEnvironment shardedOptimizedEnv() {
        var env = new MockEnvironment()
                .withProperty(OrderShardRouting.PROPERTY, "true")
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.payment.combined-capture", "true")
                .withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.merchant-bulk-sql", "true")
                .withProperty("mall.order.coupon.bind-batches", "true");
        env.setActiveProfiles("sharding");
        return env;
    }

    private LocalPaymentTransactions paymentTx(MockEnvironment env) {
        var target = new LocalPaymentTransactions(orders, payments, env, meters);
        var proxy = new ProxyFactory(target);
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(txManager);
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        return (LocalPaymentTransactions) proxy.getProxy();
    }

    private OrderServiceImpl orderService(LocalPayments localPayments, CouponFeignClient couponClient, MockEnvironment env) {
        var service = new OrderServiceImpl(
                orders,
                mock(StringRedisTemplate.class),
                mock(LuaScriptExecutor.class),
                txTemplate,
                mock(OrderCommitMetrics.class),
                couponClient,
                mock(SeckillReservationStore.class),
                mock(ReleasedReservationMapper.class),
                mock(AdmissionFeignClient.class),
                localPayments);
        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(meters);
        service.configureOptimizations(env, provider);
        return service;
    }

    private void insertOpenOrder(String orderId, long userId, Long couponId, BigDecimal payAmount) {
        JdbcTemplate target = OrderShardRouting.databaseShard(userId) == 0 ? jdbc0 : jdbc1;
        int table = OrderShardRouting.tableShard(userId);
        target.update("""
                INSERT INTO seckill_order_%d(order_id, user_id, activity_id, product_code, merchant_id, product_name,
                    seckill_price, quantity, total_amount, coupon_id, discount_amount, pay_amount, status)
                VALUES(?, ?, 2001, 'SKU-1', 10, 'Item', 80.00, 1, 80.00, ?, ?, ?, 0)
                """.formatted(table), orderId, userId, couponId, couponId == null ? BigDecimal.ZERO : DISCOUNT, payAmount);
    }

    private static CouponLockResult validLock(long couponId) {
        CouponLockResult lock = new CouponLockResult();
        lock.setUserCouponId(couponId);
        lock.setMerchantId(10L);
        lock.setType(CouponPricing.TYPE_FIXED);
        lock.setDiscountValue(DISCOUNT);
        lock.setThreshold(new BigDecimal("50.00"));
        lock.setTarget(CouponPricing.TARGET_ALL);
        lock.setDiscountAmount(DISCOUNT);
        lock.setPayAmount(PAY);
        return lock;
    }

    private void clearLogs() {
        RecordingH2Driver.clear(url0);
        RecordingH2Driver.clear(url1);
    }

    @Test
    void cancellationAndRestorationOnlyTouchTheRequestedPhysicalTableAndExactTuple() {
        jdbc1.update("""
                INSERT INTO seckill_order_1(order_id,user_id,activity_id,stock_bucket,create_time,status)
                VALUES ('old1',5,42,2,DATEADD('HOUR',-1,NOW()),0),
                       ('old2',13,42,3,DATEADD('HOUR',-1,NOW()),0),
                       ('wrongBucket',5,42,3,DATEADD('HOUR',-1,NOW()),0),
                       ('paid',13,42,3,DATEADD('HOUR',-1,NOW()),1)
                """);
        var batch = List.of(expiredOrder("old1", 5, 2), expiredOrder("old2", 13, 3),
                expiredOrder("wrongBucket", 5, 2), expiredOrder("paid", 13, 3));
        RecordingH2Driver.clear(url0);
        RecordingH2Driver.clear(url1);
        assertEquals(2, orders.cancelExpiredBatch(42L, batch));
        assertEquals(2, orders.markRestoredBatch(42L, batch));
        var other = RecordingH2Driver.statements(url0);
        var actual = RecordingH2Driver.statements(url1);
        assertEquals(2, other.size() + actual.size());
        assertTrue(other.isEmpty());
        assertTrue(actual.stream().allMatch(sql -> sql.contains("seckill_order_1")));
        assertEquals(2, jdbc1.queryForObject("SELECT COUNT(*) FROM seckill_order_1 WHERE status=2 AND stock_restored=1", Integer.class));
        assertEquals(0, jdbc1.queryForObject("SELECT status FROM seckill_order_1 WHERE order_id='wrongBucket'", Integer.class));
        assertEquals(1, jdbc1.queryForObject("SELECT status FROM seckill_order_1 WHERE order_id='paid'", Integer.class));
    }

    @Test
    void guardedCaptureStaysOnOneDatabaseAndUsesThreeStatementsForEveryTable() {
        var env = shardedOptimizedEnv().withProperty("mall.order.payment.guarded-capture-percent", "100");
        var tx = paymentTx(env);
        var client = new LocalPayments(tx, payments, orders, env, meters);
        var sender = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(client, "enableAsyncPosting", sender);
        var expected = new ConfirmedPayment(PAY, 501L);
        for (long userId = 1; userId <= 8; userId++) {
            String id = "guarded-owned-" + userId;
            insertOpenOrder(id, userId, 501L, PAY);
            clearLogs();
            var receipt = client.payWithReceipt(id, userId, expected);
            assertEquals("PENDING", receipt.merchantStatus().name());
            boolean first = OrderShardRouting.databaseShard(userId) == 0;
            var statements = RecordingH2Driver.statements(first ? url0 : url1);
            assertTrue(RecordingH2Driver.statements(first ? url1 : url0).isEmpty());
            assertEquals(3, statements.size());
            String table = "seckill_order_" + OrderShardRouting.tableShard(userId);
            assertEquals(2, statements.stream().filter(sql -> sql.contains(table)).count());
            assertTrue(statements.get(1).contains("local_channel_charge"));
            assertEquals(3, orders.paymentStatus(id, userId));
            assertEquals(0, payments.charge(userId, id).capturedAmount().compareTo(PAY));
            assertEquals("PENDING", client.payWithReceipt(id, userId, expected).merchantStatus().name());
            org.mockito.Mockito.verify(sender).publish(new Delivery(userId, id));
        }
        assertEquals(8.0, meters.get("mall.order.payment.capture.guarded.committed").counter().count());
        assertEquals(8.0, meters.get("mall.order.payment.capture.guarded.rechecked").counter().count());
        org.mockito.Mockito.verifyNoMoreInteractions(sender);
    }

    @Test
    void guardedShardRollsBackTentativeStatusOnDuplicateAndInactiveConstraint() {
        var tx = paymentTx(shardedOptimizedEnv());
        var confirm = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("guard-provider", 5L, 501L, PAY);
        jdbc1.update("""
                INSERT INTO local_channel_charge(user_id, order_id, captured_amount, captured_at)
                VALUES (5, 'guard-provider', 60.00, NOW())
                """);
        assertFalse(tx.tryConfirmedCapture(5L, "guard-provider", confirm));
        assertEquals(0, orders.paymentStatus("guard-provider", 5L));
        assertEquals(new BigDecimal("60.00"), payments.charge(5L, "guard-provider").capturedAmount());
        insertOpenOrder("guard-constraint", 2L, 501L, PAY);
        jdbc0.execute("ALTER TABLE seckill_order_2 DROP COLUMN active_flag");
        jdbc0.execute("ALTER TABLE seckill_order_2 ADD active_flag INT DEFAULT NULL");
        assertFalse(tx.tryConfirmedCapture(2L, "guard-constraint", confirm));
        assertEquals(0, orders.paymentStatus("guard-constraint", 2L));
        assertNull(payments.charge(2L, "guard-constraint"));
    }

    @Test
    void outboxAcknowledgesOnlyTheExactSentBuyerAndOrderAcrossShards() {
        insertOpenOrder("same", 1, null, TOTAL);
        insertOpenOrder("same", 5, null, TOTAL);
        insertOpenOrder("other", 5, null, TOTAL);
        List<SeckillOrder> sent = List.of(orders.findOwned("same", 1), orders.findOwned("other", 5));
        clearLogs();
        txTemplate.executeWithoutResult(status -> {
            var locked = orders.lockAcknowledgeableEvents(1, sent);
            assertEquals(List.of("1/same", "5/other"),
                    locked.stream().map(o -> o.getUserId() + "/" + o.getOrderId()).sorted().toList());
            assertEquals(2, orders.acknowledgeEvents(1, sent));
        });
        assertEquals(2, RecordingH2Driver.statements(url0).size());
        assertEquals(2, RecordingH2Driver.statements(url1).size());
        assertEquals(0, orders.findOwned("same", 1).getEventFlags());
        assertEquals(0, orders.findOwned("other", 5).getEventFlags());
        assertEquals(1, orders.findOwned("same", 5).getEventFlags());
        assertEquals(0, orders.acknowledgeEvents(1, sent));
    }

    @Test
    void narrowOrderReadsKeepTheExactBuyerAndSinglePhysicalShard() {
        insertOpenOrder("view", 1, 501L, PAY);
        insertOpenOrder("view", 5, 502L, PAY);
        clearLogs();
        var a = orders.readReceiptResult(2001L, 1L, "view");
        assertEquals(501L, a.getCouponId());
        assertEquals(PAY, a.getPayAmount());
        assertEquals(1, RecordingH2Driver.statements(url0).size());
        assertTrue(RecordingH2Driver.statements(url1).isEmpty());
        clearLogs();
        var b = orders.readOwnedResult("view", 5);
        assertEquals(502L, b.getCouponId());
        assertEquals(5L, b.getUserId());
        assertEquals(1, RecordingH2Driver.statements(url1).size());
        assertTrue(RecordingH2Driver.statements(url0).isEmpty());
        assertNull(orders.readReceiptResult(2002L, 5L, "view"));
        assertNull(orders.readOwnedResult("view", 9));
    }

    @Test
    void fullOutboxPageCanLockAndAcknowledgeAcrossShards() {
        var sent = java.util.stream.IntStream.range(0, 512).mapToObj(i -> {
            var order = new SeckillOrder();
            order.setOrderId("full-" + i);
            order.setUserId(1L + i);
            return order;
        }).toList();
        insertOpenOrder("full-0", 1, null, TOTAL);
        insertOpenOrder("full-511", 512, null, TOTAL);
        insertOpenOrder("full-511", 1, null, TOTAL);
        txTemplate.executeWithoutResult(status -> {
            assertEquals(2, orders.lockAcknowledgeableEvents(1, sent).size());
            assertEquals(2, orders.acknowledgeEvents(1, sent));
        });
        assertEquals(1, orders.findOwned("full-511", 1).getEventFlags());
    }

    @Test
    void idleAndActiveOutboxWindowsReachAllEightTablesOnceInsteadOfFiveTimes() {
        RecordingH2Driver.clear(url0);
        RecordingH2Driver.clear(url1);
        for (int flags = 1; flags <= 5; flags++) {
            assertTrue(orders.pendingEvents(flags, null, null, 512).isEmpty());
        }
        assertEquals(40, RecordingH2Driver.statements(url0).size() + RecordingH2Driver.statements(url1).size());
        RecordingH2Driver.clear(url0);
        RecordingH2Driver.clear(url1);
        assertTrue(orders.pendingEventWindow(512).isEmpty());
        assertEquals(8, RecordingH2Driver.statements(url0).size() + RecordingH2Driver.statements(url1).size());
        jdbc1.update("INSERT INTO seckill_order_3(order_id,user_id,event_flags) VALUES ('late',7,5)");
        jdbc0.update("INSERT INTO seckill_order_1(order_id,user_id,event_flags) VALUES ('early',1,1),('done',9,0)");
        clearLogs();
        var pending = orders.pendingEventWindow(512);
        assertEquals(8, RecordingH2Driver.statements(url0).size() + RecordingH2Driver.statements(url1).size());
        assertEquals(List.of("early", "late"), pending.stream().map(SeckillOrder::getOrderId).toList());
        assertEquals(List.of(1, 5), pending.stream().map(SeckillOrder::getEventFlags).toList());
        assertEquals(List.of(1L, 7L), pending.stream().map(SeckillOrder::getUserId).toList());
        assertEquals(1, orders.pendingEventWindow(1).size());
    }

    @Test
    void checkoutProjectionReadsExactlyOneShardForEachBuyerAndNeverUsesTheAdjacentLedger() {
        var env = shardedOptimizedEnv();
        var service = new LocalPayments(paymentTx(env), payments, orders, env, meters);
        for (long userId = 1; userId <= 8; userId++) {
            String key = "checkout-view-" + userId;
            insertOpenOrder(key, userId, null, TOTAL);
            var jdbc = OrderShardRouting.databaseShard(userId) == 0 ? jdbc0 : jdbc1;
            jdbc.update("UPDATE seckill_order_" + OrderShardRouting.tableShard(userId)
                    + " SET status=1 WHERE user_id=? AND order_id=?", userId, key);
            jdbc.update("""
                    INSERT INTO order_payment_ledger(user_id,order_id,captured_amount,paid_at,state,reason)
                    VALUES(?,?,80.00,NOW(),'PAID','SETTLED')
                    """, userId + 8, key);
            clearLogs();
            var hidden = (com.mall.order.domain.dto.CheckoutOrderView) service.checkoutView(key, userId);
            assertNull(hidden.getPayment());
            assertReadRoute(userId, 1);
            jdbc.update("UPDATE order_payment_ledger SET user_id=? WHERE order_id=?", userId, key);
            clearLogs();
            var mine = (com.mall.order.domain.dto.CheckoutOrderView) service.checkoutView(key, userId);
            assertEquals(key, mine.getPayment().orderId());
            assertEquals(TOTAL, mine.getPayment().capturedAmount());
            assertReadRoute(userId, 1);
        }
    }

    @Test
    void joinedReadsUseOnlyTheOwnersTableAndNeverAttachAnotherBuyersLedgerOrCharge() {
        var env = shardedOptimizedEnv();
        var localPayments = new LocalPayments(paymentTx(env), payments, orders, env, meters);
        for (long userId = 1; userId <= 8; userId++) {
            String key = "owned-" + userId;
            insertOpenOrder(key, userId, null, TOTAL);
            var target = OrderShardRouting.databaseShard(userId) == 0 ? jdbc0 : jdbc1;
            target.update("INSERT INTO local_channel_charge(user_id,order_id,captured_amount) VALUES(?,?,80.00)", userId + 8, key);
            target.update("""
                    INSERT INTO order_payment_ledger(user_id,order_id,captured_amount,paid_at,state,reason)
                    VALUES(?,?,80.00,NOW(),'PAID','SETTLED')
                    """, userId + 8, key);
            clearLogs();
            assertNull(localPayments.detail(key, userId));
            assertFalse(orders.findOwnedWithCharge(key, userId).charged());
            assertReadRoute(userId, 2);
            long otherBuyer = userId + 8;
            clearLogs();
            assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                    assertThrows(BizException.class, () -> localPayments.detail(key, otherBuyer)).getCode());
            assertNull(orders.findOwnedWithCharge(key, otherBuyer));
            assertReadRoute(otherBuyer, 2);
        }
    }

    private void assertReadRoute(long userId, int expected) {
        boolean first = OrderShardRouting.databaseShard(userId) == 0;
        assertTrue(RecordingH2Driver.statements(first ? url1 : url0).isEmpty());
        var calls = RecordingH2Driver.statements(first ? url0 : url1);
        assertEquals(expected, calls.size());
        assertTrue(calls.stream().allMatch(sql -> sql.contains("seckill_order_" + OrderShardRouting.tableShard(userId))));
    }

    @Test
    void receiptReadsExactlyThreeUnlockedRowsFromTheBuyersShard() {
        var tx = paymentTx(shardedOptimizedEnv());
        for (long userId = 1; userId <= 8; userId++) {
            insertOpenOrder("same-id", userId, userId, PAY);
            boolean first = OrderShardRouting.databaseShard(userId) == 0;
            if (first) {
                payments.capture(userId, "same-id", PAY);
            }
            clearLogs();
            var state = first ? PaymentReceipt.State.CAPTURED : PaymentReceipt.State.UNCONFIRMED;
            var buyer = Long.toString(userId);
            assertEquals(new PaymentReceipt("same-id", buyer, buyer, "70.00", state), tx.receiptInSnapshot("same-id", userId));
            assertTrue(RecordingH2Driver.statements(first ? url1 : url0).isEmpty());
            var statements = RecordingH2Driver.statements(first ? url0 : url1);
            assertEquals(3, statements.size());
            assertTrue(statements.stream().allMatch(sql -> sql.startsWith("SELECT") && !sql.contains("FOR UPDATE")));
            assertTrue(statements.get(0).contains("seckill_order_" + OrderShardRouting.tableShard(userId)));
            assertTrue(statements.get(1).contains("local_channel_charge"));
            assertTrue(statements.get(2).contains("order_payment_ledger"));
        }
    }

    @Test
    void combinedChargeAndLedgerAreReadFromOnePhysicalDatabase() {
        jdbc1.update("INSERT INTO local_channel_charge(user_id,order_id,captured_amount) VALUES(5,'joined',15.00)");
        RecordingH2Driver.clear(url0);
        RecordingH2Driver.clear(url1);
        assertEquals("joined", payments.confirmation(5L, "joined").charge().orderId());
        assertTrue(RecordingH2Driver.statements(url0).isEmpty());
        assertEquals(1, RecordingH2Driver.statements(url1).size());
    }

    private static SeckillOrder expiredOrder(String id, long buyer, int bucket) {
        var order = new SeckillOrder();
        order.setOrderId(id);
        order.setUserId(buyer);
        order.setStockBucket(bucket);
        return order;
    }

    @Test
    void shardingTopologyCombinedReadsAndSingleCaptureRouteStrictlyToOnePhysicalShard() {
        assertTrue(OrderShardRouting.verifyShardingTopology(shardedDataSource));
        var env = shardedOptimizedEnv();
        var tx = paymentTx(env);
        var localPayments = new LocalPayments(tx, payments, orders, env, meters);
        var unusedClient = mock(CouponFeignClient.class);
        var service = orderService(localPayments, unusedClient, env);

        insertOpenOrder("d0-open", 9L, null, TOTAL);
        insertOpenOrder("d1-paid", 5L, null, TOTAL);
        jdbc1.update("""
                INSERT INTO order_payment_ledger(user_id, order_id, captured_amount, paid_at, state, reason)
                VALUES(5, 'd1-paid', 80.00, NOW(), 'PAID', 'SETTLED')
                """);

        clearLogs();
        assertNull(localPayments.detail("d0-open", 9L));
        assertEquals(1, RecordingH2Driver.statements(url0).size(), () -> String.join(" | ", RecordingH2Driver.statements(url0)));
        assertEquals(0, RecordingH2Driver.statements(url1).size());
        assertTrue(RecordingH2Driver.statements(url0).get(0).contains("seckill_order_1"));
        assertTrue(RecordingH2Driver.statements(url0).stream().noneMatch(sql -> sql.contains("seckill_order_0")
                || sql.contains("seckill_order_2") || sql.contains("seckill_order_3")));

        clearLogs();
        var ledger = localPayments.detail("d1-paid", 5L);
        assertNotNull(ledger);
        assertEquals(State.PAID, ledger.state());
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertEquals(1, RecordingH2Driver.statements(url1).size(), () -> String.join(" | ", RecordingH2Driver.statements(url1)));
        assertTrue(RecordingH2Driver.statements(url1).get(0).contains("seckill_order_1"));

        insertOpenOrder("d1-cap", 6L, 901L, PAY);
        clearLogs();
        assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(6L, "d1-cap", new ConfirmedPayment(PAY, 901L)));
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertEquals(4, RecordingH2Driver.statements(url1).size());
        assertEquals(1, jdbc1.queryForObject("SELECT COUNT(*) FROM seckill_order_2 WHERE order_id='d1-cap' AND status=3", Integer.class));
        assertEquals(1, jdbc1.queryForObject("SELECT COUNT(*) FROM local_channel_charge WHERE order_id='d1-cap'", Integer.class));

        clearLogs();
        var applied = tx.apply(6L, "d1-cap", com.mall.order.domain.dto.LocalPayment.Event.CAPTURE, PAY);
        assertEquals(State.PAID, applied.state());
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertTrue(RecordingH2Driver.statements(url1).stream().anyMatch(sql ->
                sql.contains("FROM local_channel_charge") && sql.contains("LEFT JOIN order_payment_ledger")));
        assertTrue(RecordingH2Driver.statements(url1).stream().noneMatch(sql -> sql.contains("seckill_order_0")
                || sql.contains("seckill_order_1") || sql.contains("seckill_order_3")));

        insertOpenOrder("d1-pre", 14L, null, TOTAL);
        jdbc1.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES(14, 'd1-pre', 80.00, NOW())");
        clearLogs();
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.applyCoupon("d1-pre", 14L, 999L)).getCode());
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertEquals(1, RecordingH2Driver.statements(url1).size(), () -> String.join(" | ", RecordingH2Driver.statements(url1)));
        assertTrue(RecordingH2Driver.statements(url1).get(0).contains("seckill_order_2"));
        verifyNoInteractions(unusedClient);
    }

    @Test
    void shardedBatchCaptureCouponBindAndMerchantPostingRouteStrictlyPerTableShardAndRejectCrossShard() {
        var env = shardedOptimizedEnv();
        var tx = paymentTx(env);
        var localPayments = new LocalPayments(tx, payments, orders, env, meters);
        var couponClient = mock(CouponFeignClient.class);
        var service = orderService(localPayments, couponClient, env);
        var confirmed = new ConfirmedPayment(PAY, 501L);

        long[] ds0Table1Users = {1L, 9L, 17L, 25L};
        long[] ds1Table2Users = {6L, 14L, 22L, 30L};
        var bindBatch = new ArrayList<LocalCouponBindBatcher.BindRequest>();
        for (long uid : ds1Table2Users) {
            String oid = "bind-d1-" + uid;
            insertOpenOrder(oid, uid, null, TOTAL);
            var order = new SeckillOrder();
            order.setOrderId(oid);
            order.setUserId(uid);
            order.setTotalAmount(TOTAL);
            bindBatch.add(new LocalCouponBindBatcher.BindRequest(order, uid, validLock(8000L + uid)));
        }

        clearLogs();
        assertTrue(service.tryBindCouponBatch(bindBatch));
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertEquals(4, RecordingH2Driver.statements(url1).size());
        assertTrue(RecordingH2Driver.statements(url1).stream().allMatch(sql -> !sql.contains("seckill_order_0")
                && !sql.contains("seckill_order_1") && !sql.contains("seckill_order_3")));
        assertEquals(4, jdbc1.queryForObject(
                "SELECT COUNT(*) FROM seckill_order_2 WHERE order_id LIKE 'bind-d1-%' AND pay_amount=70.00", Integer.class));

        var captureBatch = new ArrayList<ConfirmedCapture>();
        for (long uid : ds0Table1Users) {
            String oid = "cap-d0-" + uid;
            insertOpenOrder(oid, uid, 501L, PAY);
            captureBatch.add(new ConfirmedCapture(new Delivery(uid, oid), confirmed));
        }
        clearLogs();
        assertTrue(tx.captureForDeliveryBatch(captureBatch));
        assertEquals(6, RecordingH2Driver.statements(url0).size());
        assertEquals(0, RecordingH2Driver.statements(url1).size());
        assertTrue(RecordingH2Driver.statements(url0).stream().allMatch(sql -> !sql.contains("seckill_order_0")
                && !sql.contains("seckill_order_2") && !sql.contains("seckill_order_3")));
        assertEquals(4, jdbc0.queryForObject(
                "SELECT COUNT(*) FROM seckill_order_1 WHERE order_id LIKE 'cap-d0-%' AND status=3 AND active_flag=1", Integer.class));

        insertOpenOrder("cross-tbl", 2L, 501L, PAY);
        insertOpenOrder("cross-db", 5L, 501L, PAY);
        clearLogs();
        assertFalse(tx.captureForDeliveryBatch(List.of(
                new ConfirmedCapture(new Delivery(1L, "cap-d0-1"), confirmed),
                new ConfirmedCapture(new Delivery(2L, "cross-tbl"), confirmed))));
        assertFalse(tx.captureForDeliveryBatch(List.of(
                new ConfirmedCapture(new Delivery(1L, "cap-d0-1"), confirmed),
                new ConfirmedCapture(new Delivery(5L, "cross-db"), confirmed))));
        assertFalse(service.tryBindCouponBatch(List.of(
                bindBatch.get(0),
                new LocalCouponBindBatcher.BindRequest(bindBatch.get(0).order(), 7L, validLock(9991L)))));
        assertEquals(0, RecordingH2Driver.statements(url0).size());
        assertEquals(0, RecordingH2Driver.statements(url1).size());

        var ds1CapBatch = new ArrayList<ConfirmedCapture>();
        for (long uid : new long[]{5L, 13L}) {
            String oid = "post-d1-" + uid;
            insertOpenOrder(oid, uid, 501L, PAY);
            ds1CapBatch.add(new ConfirmedCapture(new Delivery(uid, oid), confirmed));
        }
        assertTrue(tx.captureForDeliveryBatch(ds1CapBatch));

        var consumer = new PaymentCapturedConsumer(tx, env, meters, 8);
        var events = List.of(
                new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 0, "cap-d0-1", new PaymentCapturedMessage(1L, "cap-d0-1")),
                new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 1, "post-d1-5", new PaymentCapturedMessage(5L, "post-d1-5")),
                new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 2, "cap-d0-9", new PaymentCapturedMessage(9L, "cap-d0-9")),
                new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 3, "post-d1-13", new PaymentCapturedMessage(13L, "post-d1-13")));
        clearLogs();
        consumer.consume(events);
        assertEquals(2.0, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
        assertEquals(4.0, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(2, jdbc0.queryForObject(
                "SELECT COUNT(*) FROM seckill_order_1 WHERE order_id IN ('cap-d0-1','cap-d0-9') AND status=1", Integer.class));
        assertEquals(2, jdbc1.queryForObject(
                "SELECT COUNT(*) FROM seckill_order_1 WHERE order_id IN ('post-d1-5','post-d1-13') AND status=1", Integer.class));
        assertTrue(RecordingH2Driver.statements(url0).stream().noneMatch(sql -> sql.contains("seckill_order_0")
                || sql.contains("seckill_order_2") || sql.contains("seckill_order_3")));
        assertTrue(RecordingH2Driver.statements(url1).stream().noneMatch(sql -> sql.contains("seckill_order_0")
                || sql.contains("seckill_order_2") || sql.contains("seckill_order_3")));
    }

    @Test
    void concurrentCheckoutAndMixedReplayAcrossAllEightTables() throws Exception {
        OrderShardCheckoutMysqlFixture.verifyGroupedCheckout(shardedDataSource, ds0, ds1);
    }

    @Test
    void simultaneousReplayAndRecoveryPostEachPendingOrderOnce() throws Exception {
        var tx = paymentTx(shardedOptimizedEnv());
        var deliveries = new ArrayList<Delivery>();
        for (long buyer : new long[]{1, 9, 17, 25}) {
            String id = "overlap-" + buyer;
            insertOpenOrder(id, buyer, 501L, PAY);
            assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(buyer, id, new ConfirmedPayment(PAY, 501L)));
            deliveries.add(new Delivery(buyer, id));
        }
        assertEquals(1, tx.postCapturedBatch(deliveries.subList(0, 1)));
        var pool = Executors.newFixedThreadPool(2);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try {
            var attempts = new ArrayList<Future<Integer>>();
            for (var batch : List.of(deliveries, deliveries.subList(0, 3))) {
                attempts.add(pool.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return tx.postCapturedBatch(batch);
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            assertEquals(3, attempts.get(0).get(10, TimeUnit.SECONDS) + attempts.get(1).get(10, TimeUnit.SECONDS));
        } finally {
            start.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
        assertEquals(0, tx.postCapturedBatch(deliveries));
        assertEquals(4, jdbc0.queryForObject("SELECT COUNT(*) FROM order_payment_ledger WHERE state='PAID'", Integer.class));
        assertEquals(4, jdbc0.queryForObject("SELECT COUNT(*) FROM seckill_order_1 WHERE status=1 AND event_flags=3", Integer.class));
        assertEquals(0, jdbc0.queryForObject("SELECT COUNT(*) FROM local_channel_charge WHERE next_attempt IS NOT NULL", Integer.class));
    }

    @Test
    void recoveryReplaysOnlyPendingPostingsInEachPhysicalTable() {
        var env = shardedOptimizedEnv();
        var tx = paymentTx(env);
        var consumer = new PaymentCapturedConsumer(tx, env, meters, 8);
        var records = new ArrayList<ConsumerRecord<String, PaymentCapturedMessage>>();
        var expected = new ConfirmedPayment(PAY, 501L);
        for (long user : new long[]{1, 5, 9, 13, 17}) {
            String id = "replay-" + user;
            insertOpenOrder(id, user, 501L, PAY);
            assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(user, id, expected));
            records.add(new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, user, id, new PaymentCapturedMessage(user, id)));
        }
        consumer.consume(records.subList(0, 2));
        clearLogs();
        consumer.consume(records);
        assertEquals(5, RecordingH2Driver.statements(url0).size());
        assertEquals(5, RecordingH2Driver.statements(url1).size());
        assertEquals(2.0, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(5.0, meters.get("mall.order.payment.merchant.posted").counter().count());
        clearLogs();
        consumer.consume(records);
        assertEquals(1, RecordingH2Driver.statements(url0).size());
        assertEquals(1, RecordingH2Driver.statements(url1).size());
        assertEquals(5.0, meters.get("mall.order.payment.merchant.posted").counter().count());
        assertEquals(3, jdbc0.queryForObject("SELECT COUNT(*) FROM order_payment_ledger WHERE state='PAID'", Integer.class));
        assertEquals(2, jdbc1.queryForObject("SELECT COUNT(*) FROM order_payment_ledger WHERE state='PAID'", Integer.class));
    }

    @Test
    void shardedBindBatcherRunsIndependentShardLanesInParallelWithoutCrossShardBlocking() throws Exception {
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var batcher = new LocalCouponBindBatcher(batch -> true, true, true, meters, 5000, 1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var ds0Order = new SeckillOrder();
            ds0Order.setOrderId("s0");
            ds0Order.setUserId(1L);
            ds0Order.setTotalAmount(TOTAL);
            var ds1Order = new SeckillOrder();
            ds1Order.setOrderId("s1");
            ds1Order.setUserId(4L);
            ds1Order.setTotalAmount(TOTAL);

            var f0 = pool.submit(() -> batcher.bind(
                    new LocalCouponBindBatcher.BindRequest(ds0Order, 1L, validLock(101L)),
                    req -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return "ds0";
                    },
                    req -> "batch-ds0"));
            var f1 = pool.submit(() -> batcher.bind(
                    new LocalCouponBindBatcher.BindRequest(ds1Order, 4L, validLock(102L)),
                    req -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return "ds1";
                    },
                    req -> "batch-ds1"));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(2, batcher.activeLanes());
            release.countDown();
            assertEquals("ds0", f0.get(3, TimeUnit.SECONDS));
            assertEquals("ds1", f1.get(3, TimeUnit.SECONDS));
            assertEquals(0, batcher.activeLanes());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
