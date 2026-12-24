package com.mall.order.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.R;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderCommitMetrics;
import com.mall.order.service.OrderShardRouting;
import com.mall.order.service.PaymentCapturePublisher;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class OrderShardCheckoutMysqlFixture {

    private static final BigDecimal DISCOUNT = new BigDecimal("10.00");
    private static final BigDecimal PAY = new BigDecimal("70.00");
    private static final String JDBC_PARAMS =
            "?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false";

    private OrderShardCheckoutMysqlFixture() {
    }

    public static void verifyBatchedAndEightShardCheckout(
            String host, int port, String rootPassword, DataSource singleDs) throws Exception {
        verifySingleDbBatched(singleDs);
        verifyEightPhysicalShards(host, port, rootPassword);
    }

    private static void verifySingleDbBatched(DataSource ds) throws Exception {
        var jdbc = new JdbcTemplate(ds);
        String prefix = "it-batched-";
        long activityId = 94501L;
        int count = 32;
        var env = new MockEnvironment()
                .withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.payment.combined-capture", "true")
                .withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.capture-workers", "2")
                .withProperty("mall.order.coupon.bind-batches", "true")
                .withProperty("mall.order.coupon.bind-workers", "2");
        try {
            runCheckout(ds, env, prefix, count, 8, (orderId, userId) -> jdbc.update("""
                    INSERT INTO seckill_order(order_id, user_id, activity_id, product_code, merchant_id, product_name,
                        seckill_price, quantity, total_amount, coupon_id, discount_amount, pay_amount, stock_bucket, status, create_time)
                    VALUES(?, ?, ?, 'SKU-IT', 10, 'Item', 80.00, 1, 80.00, NULL, 0.00, 80.00, 0, 0, NOW())
                    """, orderId, userId, activityId));
            assertEquals(count, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM seckill_order WHERE order_id LIKE ? AND status = 3 AND coupon_id IS NOT NULL AND pay_amount = 70.00",
                    Integer.class, prefix + "%"));
            assertEquals(count, jdbc.queryForObject(
                    "SELECT COUNT(*) FROM local_channel_charge WHERE order_id LIKE ? AND captured_amount = 70.00",
                    Integer.class, prefix + "%"));
        } finally {
            jdbc.update("DELETE FROM order_payment_ledger WHERE order_id LIKE ?", prefix + "%");
            jdbc.update("DELETE FROM local_channel_charge WHERE order_id LIKE ?", prefix + "%");
            jdbc.update("DELETE FROM seckill_order WHERE order_id LIKE ?", prefix + "%");
        }
    }

    private static void verifyEightPhysicalShards(String host, int port, String rootPassword) throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String ds0Name = "order_it_ds0_" + suffix;
        String ds1Name = "order_it_ds1_" + suffix;
        String baseUrl = "jdbc:mysql://" + host + ":" + port + "/";
        var admin = new JdbcTemplate(new DriverManagerDataSource(baseUrl + "mysql" + JDBC_PARAMS, "root", rootPassword));
        try {
            for (String schema : List.of(ds0Name, ds1Name)) {
                admin.execute("CREATE DATABASE `" + schema + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci");
                admin.execute("CREATE TABLE `" + schema + "`.local_channel_charge LIKE mall_order.local_channel_charge");
                admin.execute("CREATE TABLE `" + schema + "`.order_payment_ledger LIKE mall_order.order_payment_ledger");
                for (int t = 0; t < 4; t++) {
                    admin.execute("CREATE TABLE `" + schema + "`.seckill_order_" + t + " LIKE mall_order.seckill_order");
                }
            }
            try (HikariDataSource ds0 = pool(baseUrl + ds0Name + JDBC_PARAMS, rootPassword);
                 HikariDataSource ds1 = pool(baseUrl + ds1Name + JDBC_PARAMS, rootPassword)) {
                String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
                byte[] rules = yaml.substring(yaml.indexOf("rules:")).getBytes(StandardCharsets.UTF_8);
                try (ShardingSphereDataSource sharded = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory
                        .createDataSource(Map.of("ds0", ds0, "ds1", ds1), rules)) {
                    assertTrue(OrderShardRouting.verifyShardingTopology(sharded));
                    var env = new MockEnvironment()
                            .withProperty(OrderShardRouting.PROPERTY, "true")
                            .withProperty("mall.order.payment.async-posting", "true")
                            .withProperty("mall.order.payment.combined-read", "true")
                            .withProperty("mall.order.payment.combined-capture", "true")
                            .withProperty("mall.order.payment.capture-batches", "true")
                            .withProperty("mall.order.payment.capture-workers", "2")
                            .withProperty("mall.order.coupon.bind-batches", "true")
                            .withProperty("mall.order.coupon.bind-workers", "2");
                    env.setActiveProfiles("sharding");
                    var jdbc0 = new JdbcTemplate(ds0);
                    var jdbc1 = new JdbcTemplate(ds1);
                    String prefix = "it-shard-";
                    long activityId = 94508L;
                    int count = 32;
                    runCheckout(sharded, env, prefix, count, 8, (orderId, userId) -> {
                        JdbcTemplate target = OrderShardRouting.databaseShard(userId) == 0 ? jdbc0 : jdbc1;
                        int table = OrderShardRouting.tableShard(userId);
                        target.update("""
                                INSERT INTO seckill_order_%d(order_id, user_id, activity_id, product_code, merchant_id, product_name,
                                    seckill_price, quantity, total_amount, coupon_id, discount_amount, pay_amount, stock_bucket, status, create_time)
                                VALUES(?, ?, ?, 'SKU-IT', 10, 'Item', 80.00, 1, 80.00, NULL, 0.00, 80.00, 0, 0, NOW())
                                """.formatted(table), orderId, userId, activityId);
                    });
                    for (int t = 0; t < 4; t++) {
                        assertEquals(4, jdbc0.queryForObject(
                                "SELECT COUNT(*) FROM seckill_order_%d WHERE order_id LIKE ? AND status = 3 AND coupon_id IS NOT NULL AND pay_amount = 70.00".formatted(t),
                                Integer.class, prefix + "%"));
                        assertEquals(4, jdbc1.queryForObject(
                                "SELECT COUNT(*) FROM seckill_order_%d WHERE order_id LIKE ? AND status = 3 AND coupon_id IS NOT NULL AND pay_amount = 70.00".formatted(t),
                                Integer.class, prefix + "%"));
                    }
                    int charges = jdbc0.queryForObject(
                            "SELECT COUNT(*) FROM local_channel_charge WHERE order_id LIKE ? AND captured_amount = 70.00",
                            Integer.class, prefix + "%")
                            + jdbc1.queryForObject(
                            "SELECT COUNT(*) FROM local_channel_charge WHERE order_id LIKE ? AND captured_amount = 70.00",
                            Integer.class, prefix + "%");
                    assertEquals(count, charges);
                }
            }
        } finally {
            admin.execute("DROP DATABASE IF EXISTS `" + ds0Name + "`");
            admin.execute("DROP DATABASE IF EXISTS `" + ds1Name + "`");
        }
    }

    @FunctionalInterface
    private interface OrderSeeder {
        void seed(String orderId, long userId);
    }

    private static void runCheckout(
            DataSource ds, MockEnvironment env, String prefix, int count, int threads, OrderSeeder seeder) throws Exception {
        var meters = new SimpleMeterRegistry();
        var txManager = new DataSourceTransactionManager(ds);
        var txTemplate = new TransactionTemplate(txManager);
        var cfg = new MybatisConfiguration(new Environment("it-" + prefix, new SpringManagedTransactionFactory(), ds));
        cfg.setMapUnderscoreToCamelCase(true);
        cfg.addMapper(SeckillOrderMapper.class);
        cfg.addMapper(LocalPaymentMapper.class);
        var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(cfg));
        var orderMapper = session.getMapper(SeckillOrderMapper.class);
        var paymentMapper = session.getMapper(LocalPaymentMapper.class);

        var rawTx = new LocalPaymentTransactions(orderMapper, paymentMapper, env, meters);
        var proxy = new ProxyFactory(rawTx);
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(txManager);
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        var paymentTx = (LocalPaymentTransactions) proxy.getProxy();
        var localPayments = new LocalPayments(paymentTx, paymentMapper, orderMapper, env, meters);
        var enableAsync = LocalPayments.class.getDeclaredMethod("enableAsyncPosting", PaymentCapturePublisher.class);
        enableAsync.setAccessible(true);
        enableAsync.invoke(localPayments, mock(PaymentCapturePublisher.class));

        var couponClient = mock(CouponFeignClient.class);
        when(couponClient.lockCoupon(any())).thenAnswer(inv -> {
            CouponLockRequest req = inv.getArgument(0);
            var lock = new CouponLockResult();
            lock.setUserCouponId(req.getUserCouponId());
            lock.setMerchantId(10L);
            lock.setType(CouponPricing.TYPE_FIXED);
            lock.setDiscountValue(DISCOUNT);
            lock.setThreshold(new BigDecimal("50.00"));
            lock.setTarget(CouponPricing.TARGET_ALL);
            lock.setDiscountAmount(DISCOUNT);
            lock.setPayAmount(PAY);
            return R.ok(lock);
        });

        var service = new OrderServiceImpl(
                orderMapper,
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

        for (int i = 0; i < count; i++) {
            seeder.seed(prefix + i, 930_000L + i);
        }

        var errors = new CopyOnWriteArrayList<Throwable>();
        var nextIdx = new AtomicInteger();
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(threads);
        try {
            var futures = new ArrayList<Future<?>>(threads);
            for (int w = 0; w < threads; w++) {
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    while (true) {
                        int i = nextIdx.getAndIncrement();
                        if (i >= count) {
                            return;
                        }
                        long uid = 930_000L + i;
                        String oid = prefix + i;
                        long cid = 980_000L + i;
                        try {
                            service.applyCoupon(oid, uid, cid);
                            var receipt = localPayments.payWithReceipt(oid, uid, new ConfirmedPayment(PAY, cid));
                            if (receipt.merchantStatus() != MerchantStatus.PENDING) {
                                errors.add(new AssertionError("Unexpected receipt status for " + oid + ": " + receipt));
                            }
                            var pendingDetail = localPayments.detail(oid, uid);
                            if (pendingDetail != null) {
                                errors.add(new AssertionError("Expected null pending ledger before posting for " + oid + ": " + pendingDetail));
                            }
                        } catch (Throwable failure) {
                            errors.add(failure);
                        }
                    }
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            assertTrue(errors.isEmpty(), () -> "Unexpected checkout errors: " + errors);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            meters.close();
        }
    }

    private static HikariDataSource pool(String url, String password) {
        var cfg = new HikariConfig();
        cfg.setJdbcUrl(url);
        cfg.setUsername("root");
        cfg.setPassword(password);
        cfg.setMaximumPoolSize(12);
        cfg.setMinimumIdle(2);
        return new HikariDataSource(cfg);
    }
}
