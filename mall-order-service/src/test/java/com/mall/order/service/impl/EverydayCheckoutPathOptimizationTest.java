package com.mall.order.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponLockRequest;
import com.mall.common.message.CouponLockResult;
import com.mall.common.message.CouponUnlockRequest;
import com.mall.common.pricing.CouponPricing;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.config.LocalPaymentSqlMetrics;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.domain.dto.LocalPayment.State;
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
import com.mall.order.service.PaymentCapturePublisher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class EverydayCheckoutPathOptimizationTest {

    private static final BigDecimal TOTAL = new BigDecimal("80.00");
    private static final BigDecimal DISCOUNT = new BigDecimal("10.00");
    private static final BigDecimal PAY = new BigDecimal("70.00");

    private final SingleConnectionDataSource source =
            new SingleConnectionDataSource("jdbc:h2:mem:;MODE=MySQL;DATABASE_TO_UPPER=false", "sa", "", true);
    private final JdbcTemplate db = new JdbcTemplate(source);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final CountingDialect dialect = new CountingDialect();
    private final CountingTxManager txManager = new CountingTxManager(source);
    private final TransactionTemplate txTemplate = new TransactionTemplate(txManager);
    private SeckillOrderMapper orders;
    private LocalPaymentMapper payments;

    @Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
    public static class CountingDialect implements Interceptor {
        private final AtomicInteger statements = new AtomicInteger();

        void reset() {
            statements.set(0);
        }

        int count() {
            return statements.get();
        }

        @Override
        public Object intercept(Invocation call) throws Throwable {
            statements.incrementAndGet();
            var bound = ((StatementHandler) call.getTarget()).getBoundSql();
            String sql = bound.getSql()
                    .replace("DATE_SUB(NOW(), INTERVAL 15 MINUTE)", "DATEADD('MINUTE',-15,NOW())")
                    .replace(" FORCE INDEX (PRIMARY)", "")
                    .replace(" AS BINARY)", " AS VARBINARY)")
                    .replace("NOW(6) + INTERVAL 5 SECOND", "DATEADD('SECOND',5,NOW(6))")
                    .replace("NOW(6) + INTERVAL 30 SECOND", "DATEADD('SECOND',30,NOW(6))");
            SystemMetaObject.forObject(bound).setValue("sql", sql);
            return call.proceed();
        }
    }

    private static final class CountingTxManager extends DataSourceTransactionManager {
        private final AtomicInteger commits = new AtomicInteger();
        private boolean loseNextAcknowledgement;

        CountingTxManager(SingleConnectionDataSource source) {
            super(source);
        }

        void reset() {
            commits.set(0);
        }

        int commits() {
            return commits.get();
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            super.doCommit(status);
            commits.incrementAndGet();
            if (loseNextAcknowledgement) {
                loseNextAcknowledgement = false;
                throw new org.springframework.transaction.TransactionSystemException("Acknowledgement lost after commit");
            }
        }
    }

    @BeforeEach
    void setup() {
        db.execute("""
                CREATE TABLE seckill_order(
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
                """);
        db.execute("""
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
        db.execute("""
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
        var cfg = new MybatisConfiguration(new Environment("everyday", new SpringManagedTransactionFactory(), source));
        cfg.setMapUnderscoreToCamelCase(true);
        cfg.addMapper(SeckillOrderMapper.class);
        cfg.addMapper(LocalPaymentMapper.class);
        cfg.addInterceptor(dialect);
        cfg.addInterceptor(new LocalPaymentSqlMetrics(meters));
        var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(cfg));
        orders = session.getMapper(SeckillOrderMapper.class);
        payments = session.getMapper(LocalPaymentMapper.class);
    }

    @AfterEach
    void tearDown() {
        meters.close();
        source.destroy();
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
        db.update("""
                INSERT INTO seckill_order(order_id, user_id, activity_id, product_code, merchant_id, product_name,
                    seckill_price, quantity, total_amount, coupon_id, discount_amount, pay_amount, status)
                VALUES(?, ?, 2001, 'SKU-1', 10, 'Item', 80.00, 1, 80.00, ?, ?, ?, 0)
                """, orderId, userId, couponId, couponId == null ? BigDecimal.ZERO : DISCOUNT, payAmount);
    }

    private CouponLockResult validLock(long couponId) {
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

    @Test
    void receiptAndOwnedViewsMatchFullRowsAcrossStatesAndKeepPriceFallback() {
        var service = orderService(mock(LocalPayments.class), mock(CouponFeignClient.class), new MockEnvironment());
        for (int status = 0; status <= 3; status++) {
            String id = "read-" + status;
            insertOpenOrder(id, 7, status == 0 ? null : 501L, status == 0 ? null : PAY);
            db.update("UPDATE seckill_order SET status=?, stock_restored=? WHERE order_id=?", status, status == 2 ? 1 : 0, id);
            var expected = service.queryByOrderId(id, null);
            assertEquals(status == 0 ? TOTAL : PAY, expected.getPayAmount());
            dialect.reset();
            assertEquals(expected, service.queryByOrderId(id, 7L));
            assertEquals(expected, service.queryResult(2001L, 7L, id));
            assertEquals(2, dialect.count());
            assertNull(orders.readReceiptResult(2002L, 7L, id));
            assertNull(orders.readReceiptResult(2001L, 8L, id));
            assertNull(orders.readOwnedResult(id, 8L));
        }
    }

    @Test
    void deferredCaptureComparisonProvesSqlAndCommitReductionsAcrossAllThreeModes() {
        var baselineTx = paymentTx(new MockEnvironment());
        var combinedTx = paymentTx(new MockEnvironment().withProperty("mall.order.payment.combined-capture", "true"));
        var batchedTx = paymentTx(new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true"));
        var confirmed = new ConfirmedPayment(PAY, 501L);

        for (int i = 1; i <= 16; i++) {
            insertOpenOrder("base-" + i, 1000L + i, 501L, PAY);
            insertOpenOrder("comb-" + i, 2000L + i, 501L, PAY);
            insertOpenOrder("batch-" + i, 3000L + i, 501L, PAY);
        }

        dialect.reset();
        txManager.reset();
        double chargeBefore = sqlRead("charge");
        for (int i = 1; i <= 16; i++) {
            assertEquals(PostingAction.PUBLISH, baselineTx.captureForDelivery(1000L + i, "base-" + i, confirmed));
        }
        assertEquals(80, dialect.count());
        assertEquals(16, txManager.commits());
        assertEquals(16.0, sqlRead("charge") - chargeBefore);

        dialect.reset();
        txManager.reset();
        chargeBefore = sqlRead("charge");
        for (int i = 1; i <= 16; i++) {
            assertEquals(PostingAction.PUBLISH, combinedTx.captureForDelivery(2000L + i, "comb-" + i, confirmed));
        }
        assertEquals(64, dialect.count());
        assertEquals(16, txManager.commits());
        assertEquals(0.0, sqlRead("charge") - chargeBefore);
        assertEquals(16.0, meters.get("mall.checkout.optimization.hits").tag("path", "combined_capture").counter().count());

        var batchRequests = new ArrayList<ConfirmedCapture>();
        for (int i = 1; i <= 16; i++) {
            batchRequests.add(new ConfirmedCapture(new Delivery(3000L + i, "batch-" + i), confirmed));
        }
        dialect.reset();
        txManager.reset();
        chargeBefore = sqlRead("charge");
        assertTrue(batchedTx.captureForDeliveryBatch(batchRequests));
        assertEquals(5, dialect.count());
        assertEquals(1, txManager.commits());
        assertEquals(0.0, sqlRead("charge") - chargeBefore);
        assertEquals(48, count("seckill_order WHERE status=3 AND active_flag=1"));
        assertEquals(48, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
    }

    @Test
    void combinedDeferredCapturePreservesReplayProviderConflictAndRollbackGuards() {
        var tx = paymentTx(new MockEnvironment().withProperty("mall.order.payment.combined-capture", "true"));
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("c-ok", 101L, 501L, PAY);
        insertOpenOrder("c-provider", 102L, 501L, PAY);
        insertOpenOrder("c-mismatch", 103L, 501L, PAY);
        db.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES(102, 'c-provider', 70.00, NOW())");
        db.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES(103, 'c-mismatch', 60.00, NOW())");

        assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(101L, "c-ok", confirmed));
        assertEquals(PostingAction.ALREADY_PENDING, tx.captureForDelivery(101L, "c-ok", confirmed));
        assertEquals(PostingAction.CONFIRM, tx.captureForDelivery(102L, "c-provider", confirmed));
        assertEquals(0, count("seckill_order WHERE order_id='c-provider' AND status=3"));
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> tx.captureForDelivery(103L, "c-mismatch", confirmed)).getCode());

        insertOpenOrder("c-guard", 104L, 501L, PAY);
        db.execute("ALTER TABLE seckill_order DROP COLUMN active_flag");
        db.execute("ALTER TABLE seckill_order ADD active_flag INT DEFAULT NULL");
        assertThrows(IllegalStateException.class, () -> tx.captureForDelivery(104L, "c-guard", confirmed));
        assertEquals(0, count("local_channel_charge WHERE order_id='c-guard'"));
        assertEquals(1, count("seckill_order WHERE order_id='c-guard' AND status=0"));
    }

    @Test
    void deferredCaptureBatchRollsBackOnMissingActiveFlagAndPublishesOutsideTransaction() throws Exception {
        var env = new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true");
        var tx = paymentTx(env);
        var publisher = mock(PaymentCapturePublisher.class);
        var published = new CopyOnWriteArrayList<Delivery>();
        doAnswer(inv -> {
            assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
            published.add(inv.getArgument(0));
            return null;
        }).when(publisher).publish(any());
        var localPayments = new LocalPayments(tx, payments, orders, env, meters);
        ReflectionTestUtils.invokeMethod(localPayments, "enableAsyncPosting", publisher);
        var confirmed = new ConfirmedPayment(PAY, 501L);

        for (int i = 1; i <= 4; i++) {
            insertOpenOrder("async-" + i, 4000L + i, 501L, PAY);
        }
        var gate = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(4);
        try {
            var futures = new ArrayList<Future<MerchantStatus>>();
            for (int i = 1; i <= 4; i++) {
                long uid = 4000L + i;
                String oid = "async-" + i;
                futures.add(pool.submit(() -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return localPayments.payWithReceipt(oid, uid, confirmed).merchantStatus();
                }));
            }
            gate.countDown();
            for (var future : futures) {
                assertEquals(MerchantStatus.PENDING, future.get(5, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(4, published.size());
        assertEquals(4, count("seckill_order WHERE order_id LIKE 'async-%' AND status=3"));
        assertEquals(4, count("local_channel_charge WHERE order_id LIKE 'async-%'"));

        insertOpenOrder("guard-1", 4101L, 501L, PAY);
        insertOpenOrder("guard-2", 4102L, 501L, PAY);
        db.execute("ALTER TABLE seckill_order DROP COLUMN active_flag");
        db.execute("ALTER TABLE seckill_order ADD active_flag INT DEFAULT NULL");
        var batch = List.of(
                new ConfirmedCapture(new Delivery(4101L, "guard-1"), confirmed),
                new ConfirmedCapture(new Delivery(4102L, "guard-2"), confirmed));
        assertThrows(IllegalStateException.class, () -> tx.captureForDeliveryBatch(batch));
        assertEquals(0, count("local_channel_charge WHERE order_id LIKE 'guard-%'"));
        assertEquals(2, count("seckill_order WHERE order_id LIKE 'guard-%' AND status=0"));
    }

    private static MockEnvironment wideGuardedProfile() {
        return new MockEnvironment().withProperty("mall.order.payment.capture-batches", "true")
                .withProperty("mall.order.payment.guarded-batches", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100")
                .withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.guarded-batch-limit", "32");
    }

    private List<ConfirmedCapture> guardedRows(int size) {
        var batch = new ArrayList<ConfirmedCapture>();
        for (int i = 0; i < size; i++) {
            String id = "settle-" + i;
            Long coupon = i % 2 == 0 ? null : 500L + i;
            long buyer = 7200L + i;
            var amount = coupon == null ? TOTAL : PAY;
            insertOpenOrder(id, buyer, coupon, amount);
            batch.add(new ConfirmedCapture(new Delivery(buyer, id), new ConfirmedPayment(amount, coupon)));
        }
        db.update("UPDATE seckill_order SET pay_amount=NULL WHERE order_id='settle-0'");
        return batch;
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 17, 32})
    void guardedBatchCapturesWithTwoStatementsAndDoesNotRepeatCommittedOrders(int size) {
        var tx = paymentTx(size == 16 ? new MockEnvironment() : wideGuardedProfile());
        var batch = guardedRows(size);
        dialect.reset();
        txManager.reset();
        assertTrue(tx.tryConfirmedCaptureBatch(batch));
        assertEquals(2, dialect.count());
        assertEquals(1, txManager.commits());
        assertFalse(tx.tryConfirmedCaptureBatch(batch));
        assertEquals(size, count("seckill_order WHERE status=3 AND active_flag=1"));
        assertEquals(size, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, count("order_payment_ledger"));
        for (var item : batch) {
            var buyer = item.delivery();
            assertEquals(item.confirmation().payAmount(), payments.charge(buyer.userId(), buyer.orderId()).capturedAmount());
        }
    }

    @Test
    void widerCaptureRejectsOverflowDuplicateOrderAndEveryUnrelatedWritePathBeforeSql() {
        var standard = paymentTx(new MockEnvironment());
        var wide = paymentTx(wideGuardedProfile());
        var batch = guardedRows(33);
        var seventeen = batch.subList(0, 17);
        var duplicate = new ArrayList<>(batch.subList(0, 32));
        var first = duplicate.get(0);
        duplicate.set(31, new ConfirmedCapture(new Delivery(7231, first.delivery().orderId()), first.confirmation()));
        dialect.reset();
        assertFalse(standard.tryConfirmedCaptureBatch(seventeen));
        assertFalse(wide.tryConfirmedCaptureBatch(batch));
        assertFalse(wide.tryConfirmedCaptureBatch(duplicate));
        assertFalse(wide.captureConfirmedBatch(seventeen));
        assertFalse(wide.captureForDeliveryBatch(seventeen));
        assertFalse(wide.captureBatch(seventeen.stream().map(ConfirmedCapture::delivery).toList()));
        assertEquals(0, dialect.count());
        assertEquals(33, count("seckill_order WHERE status=0"));
        assertEquals(0, count("local_channel_charge"));
    }

    @Test
    void wideCaptureRollsBackMixedStatesAndReconcilesALostCommitWithoutAnotherCharge() {
        var tx = paymentTx(wideGuardedProfile());
        var batch = guardedRows(32);
        var last = batch.get(31);
        db.update("UPDATE seckill_order SET status=2 WHERE order_id='settle-31'");
        assertFalse(tx.tryConfirmedCaptureBatch(batch));
        assertEquals(31, count("seckill_order WHERE status=0"));
        assertEquals(0, count("local_channel_charge"));
        db.update("UPDATE seckill_order SET status=0 WHERE order_id='settle-31'");
        txManager.reset();
        txManager.loseNextAcknowledgement = true;
        assertThrows(org.springframework.transaction.TransactionSystemException.class, () -> tx.tryConfirmedCaptureBatch(batch));
        assertEquals(1, txManager.commits());
        assertEquals(32, count("seckill_order WHERE status=3"));
        assertEquals(32, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertFalse(tx.tryConfirmedCaptureBatch(batch));
        var buyer = last.delivery();
        assertEquals(PostingAction.ALREADY_PENDING, tx.captureForDelivery(buyer.userId(), buyer.orderId(), last.confirmation()));
        assertEquals(32, count("local_channel_charge"));
        assertEquals(0, count("order_payment_ledger"));
    }

    @Test
    void guardedBatchRollsBackBeforeFallbackForPriceOwnerDeadlineOrPendingChargeConflicts() {
        var tx = paymentTx(new MockEnvironment());
        insertOpenOrder("cohort-1", 7001, null, TOTAL);
        insertOpenOrder("cohort-2", 7002, 502L, PAY);
        var first = new ConfirmedCapture(new Delivery(7001L, "cohort-1"), new ConfirmedPayment(TOTAL, null));
        var bound = new Delivery(7002L, "cohort-2");
        var expected = new ConfirmedPayment(PAY, 502L);
        var second = new ConfirmedCapture(bound, expected);
        txManager.reset();
        for (var other : List.of(first, new ConfirmedCapture(bound, new ConfirmedPayment(PAY, null)),
                new ConfirmedCapture(bound, new ConfirmedPayment(PAY, 503L)),
                new ConfirmedCapture(bound, new ConfirmedPayment(TOTAL, 502L)),
                new ConfirmedCapture(bound, new ConfirmedPayment(PAY.setScale(3), 502L)),
                new ConfirmedCapture(new Delivery(7001L, "cohort-2"), expected),
                new ConfirmedCapture(new Delivery(7002L, "COHORT-2"), expected))) {
            assertFalse(tx.tryConfirmedCaptureBatch(List.of(first, other)));
            assertEquals(2, count("seckill_order WHERE status=0"));
            assertEquals(0, count("local_channel_charge"));
        }
        db.update("UPDATE seckill_order SET create_time=DATEADD('HOUR',-1,NOW()) WHERE order_id='cohort-2'");
        assertFalse(tx.tryConfirmedCaptureBatch(List.of(first, second)));
        assertEquals(2, count("seckill_order WHERE status=0"));
        db.update("UPDATE seckill_order SET create_time=NOW() WHERE order_id='cohort-2'");
        db.update("INSERT INTO local_channel_charge(user_id,order_id,captured_amount) VALUES (7002,'cohort-2',?)", PAY);
        assertFalse(tx.tryConfirmedCaptureBatch(List.of(first, second)));
        assertEquals(2, count("seckill_order WHERE status=0"));
        assertEquals(1, count("local_channel_charge"));
        assertNull(payments.charge(7001L, "cohort-1"));
    }

    @Test
    void guardedBatchRejectsMissingActiveEvidenceAndNeverRetriesAnUnknownCommit() {
        var tx = paymentTx(new MockEnvironment());
        var price = new ConfirmedPayment(PAY, 501L);
        var batch = List.of(new ConfirmedCapture(new Delivery(7301L, "unknown-1"), price),
                new ConfirmedCapture(new Delivery(7302L, "unknown-2"), price));
        for (var row : batch) {
            insertOpenOrder(row.delivery().orderId(), row.delivery().userId(), 501L, PAY);
        }
        db.execute("ALTER TABLE seckill_order DROP COLUMN active_flag");
        db.execute("ALTER TABLE seckill_order ADD active_flag INT DEFAULT 1");
        db.update("UPDATE seckill_order SET active_flag=NULL WHERE user_id=7301");
        assertFalse(tx.tryConfirmedCaptureBatch(batch));
        assertEquals(0, count("local_channel_charge"));
        assertEquals(2, count("seckill_order WHERE status=0"));
        db.update("UPDATE seckill_order SET active_flag=1 WHERE user_id=7301");
        txManager.loseNextAcknowledgement = true;
        assertThrows(org.springframework.transaction.TransactionSystemException.class,
                () -> tx.tryConfirmedCaptureBatch(batch));
        assertEquals(2, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(2, count("seckill_order WHERE status=3"));
        assertFalse(tx.tryConfirmedCaptureBatch(batch));
        assertEquals(2, count("local_channel_charge"));
    }

    @Test
    void guardedCaptureUsesTwoStatementsAndRequiresFreshOwnedConfirmation() {
        var env = new MockEnvironment().withProperty("mall.order.payment.combined-capture", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100");
        var service = proxiedPayments(env);
        var publisher = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(service, "enableAsyncPosting", publisher);
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("guard-bound", 111, 501L, PAY);
        insertOpenOrder("guard-plain", 112, null, TOTAL);
        insertOpenOrder("guard-mismatch", 113, 502L, PAY);
        insertOpenOrder("guard-expired", 114, 501L, PAY);
        db.update("UPDATE seckill_order SET create_time=DATEADD('HOUR',-1,NOW()) WHERE order_id='guard-expired'");
        dialect.reset();
        txManager.reset();
        assertEquals("PENDING", service.payWithReceipt("guard-bound", 111, confirmed).merchantStatus().name());
        assertEquals("PENDING", service.payWithReceipt("guard-plain", 112, new ConfirmedPayment(TOTAL, null)).merchantStatus().name());
        assertEquals(4, dialect.count());
        assertEquals(2, txManager.commits());
        assertEquals(2.0, meters.get("mall.order.payment.capture.guarded.committed").counter().count());
        assertEquals("PENDING", service.payWithReceipt("guard-bound", 111, confirmed).merchantStatus().name());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.payWithReceipt("guard-mismatch", 113, confirmed)).getCode());
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.payWithReceipt("guard-mismatch", 113, new ConfirmedPayment(TOTAL, 502L))).getCode());
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> service.payWithReceipt("guard-mismatch", 115, confirmed)).getCode());
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.payWithReceipt("guard-expired", 114, confirmed)).getCode());
        assertEquals(2, count("seckill_order WHERE status=3 AND active_flag=1"));
        assertEquals(2, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(2, count("seckill_order WHERE status=0"));
        verify(publisher).publish(new Delivery(111, "guard-bound"));
        verify(publisher).publish(new Delivery(112, "guard-plain"));
        org.mockito.Mockito.verifyNoMoreInteractions(publisher);
    }

    @Test
    void guardedDuplicateRollsBackBeforeUsingExistingProviderEvidence() {
        var env = new MockEnvironment().withProperty("mall.order.payment.combined-capture", "true")
                .withProperty("mall.order.payment.guarded-capture-percent", "100");
        var service = proxiedPayments(env);
        var publisher = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(service, "enableAsyncPosting", publisher);
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("guard-provider", 121, 501L, PAY);
        insertOpenOrder("guard-other", 122, 501L, PAY);
        insertOpenOrder("guard-invalid", 123, 501L, PAY);
        db.update("""
                INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt)
                VALUES (121, 'guard-provider', 70.00, NOW()), (122, 'guard-other', 60.00, NOW())
                """);
        assertEquals(ResultCode.ORDER_AMOUNT_MISMATCH.getCode(),
                assertThrows(BizException.class, () -> service.payWithReceipt("guard-other", 122, confirmed)).getCode());
        assertEquals(0, count("seckill_order WHERE status<>0"));
        assertEquals("PAID", service.payWithReceipt("guard-provider", 121, confirmed).merchantStatus().name());
        assertEquals(1, count("seckill_order WHERE status=1"));
        assertEquals(1, count("order_payment_ledger WHERE state='PAID'"));
        db.execute("ALTER TABLE seckill_order DROP COLUMN active_flag");
        db.execute("ALTER TABLE seckill_order ADD active_flag INT DEFAULT NULL");
        assertThrows(IllegalStateException.class, () -> service.payWithReceipt("guard-invalid", 123, confirmed));
        assertEquals(0, count("seckill_order WHERE status=3"));
        assertEquals(2, count("local_channel_charge"));
        assertEquals(3.0, meters.get("mall.order.payment.capture.guarded.rechecked").counter().count());
        assertEquals(0.0, meters.get("mall.order.payment.capture.guarded.committed").counter().count());
        verifyNoInteractions(publisher);
    }

    @Test
    void guardedCaptureRecoversLostCommitReplyWithoutRepeatingAChargeOrPublishingBeforeCommit() {
        var env = new MockEnvironment().withProperty("mall.order.payment.guarded-capture-percent", "100")
                .withProperty("mall.order.payment.combined-read", "true");
        var service = proxiedPayments(env);
        var publisher = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(service, "enableAsyncPosting", publisher);
        var row = new Delivery(131, "guard-unknown");
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder(row.orderId(), row.userId(), 501L, PAY);
        txManager.loseNextAcknowledgement = true;
        assertThrows(org.springframework.transaction.TransactionSystemException.class,
                () -> service.payWithReceipt(row.orderId(), row.userId(), confirmed));
        assertEquals(1, count("seckill_order WHERE status=3 AND active_flag=1"));
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, count("order_payment_ledger"));
        assertEquals("PENDING", service.payWithReceipt(row.orderId(), row.userId(), confirmed).merchantStatus().name());
        verifyNoInteractions(publisher);
        var tx = paymentTx(env);
        assertEquals(1, tx.postCapturedBatch(List.of(row)));
        assertEquals(0, tx.postCapturedBatch(List.of(row)));
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NULL"));
        assertEquals(1, count("order_payment_ledger WHERE state='PAID' AND captured_amount=70.00"));
        assertEquals(1, count("seckill_order WHERE status=1"));
    }

    @Test
    void guardedInsertFailureRollsBackTheOrderAndLeavesNoPublishableWork() {
        var env = new MockEnvironment().withProperty("mall.order.payment.guarded-capture-percent", "100");
        var service = proxiedPayments(env);
        var publisher = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(service, "enableAsyncPosting", publisher);
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("guard-outage", 133, 501L, PAY);
        db.execute("ALTER TABLE local_channel_charge ADD CONSTRAINT simulate_failure CHECK (user_id<>133)");
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                () -> service.payWithReceipt("guard-outage", 133, confirmed));
        assertEquals(1, count("seckill_order WHERE status=0"));
        assertEquals(0, count("local_channel_charge"));
        assertEquals(0.0, meters.get("mall.order.payment.capture.guarded.rechecked").counter().count());
        verifyNoInteractions(publisher);
        db.execute("ALTER TABLE local_channel_charge DROP CONSTRAINT simulate_failure");
        assertEquals("PENDING", service.payWithReceipt("guard-outage", 133, confirmed).merchantStatus().name());
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        verify(publisher).publish(new Delivery(133, "guard-outage"));
    }

    @Test
    void guardedPaymentDoesNotUseCrossTableInsertSelectInShardingMode() {
        var env = new MockEnvironment().withProperty("mall.order.payment.guarded-capture-percent", "100");
        env.setActiveProfiles("sharding");
        var service = proxiedPayments(env);
        var publisher = mock(com.mall.order.service.PaymentCapturePublisher.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(service, "enableAsyncPosting", publisher);
        insertOpenOrder("guard-routing", 132, 501L, PAY);
        var receipt = service.payWithReceipt("guard-routing", 132, new ConfirmedPayment(PAY, 501L));
        assertEquals("PENDING", receipt.merchantStatus().name());
        assertEquals(0.0, meters.get("mall.order.payment.capture.guarded.percent").gauge().value());
        assertEquals(0.0, meters.get("mall.order.payment.capture.guarded.committed").counter().count());
        assertEquals(1, count("local_channel_charge WHERE user_id=132 AND order_id='guard-routing'"));
    }

    private LocalPayments proxiedPayments(MockEnvironment env) {
        var target = new LocalPayments(paymentTx(env), payments, orders, env, meters);
        var proxy = new ProxyFactory(target);
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(txManager);
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        return (LocalPayments) proxy.getProxy();
    }

    @Test
    void checkoutSnapshotRequiresExactLedgerOwnershipStatusAndPriceAndUsesOneRead() throws Exception {
        var env = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true");
        var service = new LocalPayments(paymentTx(env), payments, orders, env, meters);
        String id = "posting-view";
        insertOpenOrder(id, 6011, 101L, PAY);
        db.update("INSERT INTO order_payment_ledger(user_id,order_id,captured_amount,paid_at,state,reason) "
                + "VALUES(6012,?,70.00,NOW(),'PAID','SETTLED')", id);
        db.update("UPDATE seckill_order SET status=1 WHERE order_id=?", id);
        var missing = (com.mall.order.domain.dto.CheckoutOrderView) service.checkoutView(id, 6011);
        assertNull(missing.getPayment());
        assertThrows(BizException.class, () -> service.checkoutView(id, 6012));
        db.update("UPDATE order_payment_ledger SET user_id=6011 WHERE order_id=?", id);
        dialect.reset();
        var order = (com.mall.order.domain.dto.CheckoutOrderView) service.checkoutView(id, 6011);
        assertEquals(1, dialect.count());
        assertEquals(id, order.getPayment().orderId());
        assertEquals(PAY, order.getPayment().capturedAmount());
        var same = (com.mall.order.domain.dto.CheckoutOrderView) service.checkoutView(id, 6011);
        assertEquals(order, same);
        assertEquals(order.hashCode(), same.hashCode());
        assertFalse(order.equals(missing));
        assertFalse(missing.equals(order));
        var plain = orders.findOwned(id, 6011);
        assertFalse(plain.equals(order));
        assertFalse(order.equals(plain));
        var json = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
        var view = json.readTree(json.writeValueAsBytes(order));
        assertEquals(id, view.path("payment").path("orderId").asText());
        assertEquals("SETTLED", view.path("payment").path("reason").asText());
        assertFalse(view.has("eventFlags"));
        assertFalse(view.has("postedAt"));
        assertFalse(view.has("postingUser"));
        assertFalse(view.has("postingOrder"));
        assertFalse(json.readTree(json.writeValueAsBytes(missing)).has("payment"));
        order.setStatus(3);
        assertNull(order.getPayment());
        order.setStatus(1);
        order.setPostingOrder("other");
        assertNull(order.getPayment());
        order.setPostingOrder(id);
        order.setPostingUser(6012L);
        assertNull(order.getPayment());
        order.setPostingUser(6011L);
        order.setPayAmount(TOTAL);
        assertNull(order.getPayment());
        order.setPayAmount(null);
        assertNull(order.getPayment());
        order.setPayAmount(PAY);
        order.setPostingState(com.mall.order.domain.dto.LocalPayment.State.REFUND_PENDING);
        assertNull(order.getPayment());
        order.setPostingState(com.mall.order.domain.dto.LocalPayment.State.PAID);
        order.setReversedAmount(BigDecimal.ONE);
        assertNull(order.getPayment());
        order.setReversedAmount(BigDecimal.ZERO);
        assertNotNull(order.getPayment());
        order.setReversedAt(java.time.LocalDateTime.now());
        assertNull(order.getPayment());
        var legacy = new MockEnvironment();
        var standard = new LocalPayments(paymentTx(legacy), payments, orders, legacy, new SimpleMeterRegistry());
        assertFalse(standard.checkoutView(id, 6011) instanceof com.mall.order.domain.dto.CheckoutOrderView);
    }

    @Test
    void combinedPaymentDetailCutsLookupSqlInHalfAndEnforcesOwnershipAndSharding() {
        insertOpenOrder("det-pending", 5001L, null, TOTAL);
        insertOpenOrder("det-paid", 5002L, null, TOTAL);
        db.update("""
                INSERT INTO order_payment_ledger(user_id, order_id, captured_amount, paid_at, state, reason)
                VALUES(5002, 'det-paid', 80.00, NOW(), 'PAID', 'SETTLED')
                """);

        var splitEnv = new MockEnvironment();
        var splitPayments = proxiedPayments(splitEnv);
        txManager.reset();
        dialect.reset();
        assertNull(splitPayments.detail("det-pending", 5001L));
        assertEquals(State.PAID, splitPayments.detail("det-paid", 5002L).state());
        assertEquals(4, dialect.count());

        var combinedEnv = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true");
        assertEquals(2, txManager.commits());
        var combinedPayments = proxiedPayments(combinedEnv);
        txManager.reset();
        dialect.reset();
        double combinedBefore = sqlRead("combined");
        assertNull(combinedPayments.detail("det-pending", 5001L));
        var ledger = combinedPayments.detail("det-paid", 5002L);
        assertNotNull(ledger);
        assertEquals(State.PAID, ledger.state());
        assertEquals(2, dialect.count());
        assertEquals(2.0, sqlRead("combined") - combinedBefore);
        assertEquals(0, txManager.commits());
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> combinedPayments.detail("det-paid", 9999L)).getCode());
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> combinedPayments.detail("DET-PAID", 5002L)).getCode());
        assertEquals(ResultCode.ORDER_NOT_FOUND.getCode(),
                assertThrows(BizException.class, () -> combinedPayments.detail("missing", 5002L)).getCode());

        var shardedEnv = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true");
        shardedEnv.setActiveProfiles("sharding");
        var shardedPayments = new LocalPayments(paymentTx(shardedEnv), payments, orders, shardedEnv, meters);
        dialect.reset();
        assertEquals(State.PAID, shardedPayments.detail("det-paid", 5002L).state());
        assertEquals(2, dialect.count());
    }

    @Test
    void singleCouponBindCombinesTheChargeCheckWithTheUpdateAndPreservesTheOrderLock() {
        for (boolean guarded : List.of(false, true)) {
            String order = guarded ? "guarded-bind" : "reference-bind";
            var env = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true")
                    .withProperty("mall.order.coupon.guarded-bind", Boolean.toString(guarded));
            var client = mock(CouponFeignClient.class);
            when(client.lockCoupon(any())).thenReturn(R.ok(validLock(7051L)));
            var service = orderService(new LocalPayments(paymentTx(env), payments, orders, env, meters), client, env);
            insertOpenOrder(order, 6051L, null, TOTAL);
            dialect.reset();
            txManager.reset();
            double before = sqlRead("charge");
            assertEquals(PAY, service.applyCoupon(order, 6051L, 7051L).getPayAmount());
            assertEquals(guarded ? 3 : 4, dialect.count());
            assertEquals(guarded ? 0.0 : 1.0, sqlRead("charge") - before);
            assertEquals(1, txManager.commits());
            assertEquals(7051L, service.applyCoupon(order, 6051L, 7051L).getCouponId());
            verify(client, times(1)).lockCoupon(any());
            verify(client, never()).unlockCoupon(any());
            assertEquals(0, count("local_channel_charge"));
        }
    }

    @Test
    void guardedBindChecksAfterRemoteReservationAndReleasesOnlyOnProvenConflict() {
        var env = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.coupon.guarded-bind", "true");
        var client = mock(CouponFeignClient.class);
        var service = orderService(new LocalPayments(paymentTx(env), payments, orders, env, meters), client, env);
        assertEquals(1, meters.get("mall.order.coupon.bind.guarded").gauge().value());
        insertOpenOrder("charge-during-bind", 6052L, null, TOTAL);
        when(client.lockCoupon(any())).thenAnswer(call -> {
            db.update("INSERT INTO local_channel_charge(user_id,order_id,captured_amount) VALUES(6052,'charge-during-bind',80.00)");
            return R.ok(validLock(7052L));
        });
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.applyCoupon("charge-during-bind", 6052L, 7052L)).getCode());
        verify(client).unlockCoupon(any());
        assertEquals(1, count("seckill_order WHERE coupon_id IS NULL AND pay_amount=80.00"));
        assertEquals(1, count("local_channel_charge WHERE captured_amount=80.00"));
    }

    @Test
    void guardedBindLostReplyRetainsTheCouponAndCannotOverwriteTheSameOrder() {
        var env = new MockEnvironment().withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.coupon.guarded-bind", "true");
        var client = mock(CouponFeignClient.class);
        when(client.lockCoupon(any())).thenReturn(R.ok(validLock(7053L)));
        var service = orderService(new LocalPayments(paymentTx(env), payments, orders, env, meters), client, env);
        insertOpenOrder("bind-unknown", 6053L, null, TOTAL);
        txManager.loseNextAcknowledgement = true;
        assertThrows(org.springframework.transaction.TransactionSystemException.class,
                () -> service.applyCoupon("bind-unknown", 6053L, 7053L));
        assertEquals(PAY, service.applyCoupon("bind-unknown", 6053L, 7053L).getPayAmount());
        assertEquals(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(),
                assertThrows(BizException.class, () -> service.applyCoupon("bind-unknown", 6053L, 7054L)).getCode());
        verify(client).lockCoupon(any());
        verify(client, never()).unlockCoupon(any());
        assertEquals(1, count("seckill_order WHERE coupon_id=7053 AND pay_amount=70.00"));
    }

    @Test
    void guardedBindRejectsALateOrUnownedOrderAndStaysOffWithSharding() {
        var env = new MockEnvironment().withProperty("mall.order.coupon.guarded-bind", "true");
        env.setActiveProfiles("sharding");
        orderService(new LocalPayments(paymentTx(env), payments, orders, env, meters), mock(), env);
        assertEquals(0, meters.get("mall.order.coupon.bind.guarded").gauge().value());
        insertOpenOrder("late-bind", 6054L, null, TOTAL);
        assertEquals(0, orders.applyCouponIfUncharged(new SeckillOrderMapper.BatchCouponBind(
                "late-bind", 6055L, 7054L, DISCOUNT, PAY)));
        db.update("UPDATE seckill_order SET create_time=DATEADD('MINUTE',-15,NOW()) WHERE order_id='late-bind'");
        assertEquals(0, orders.applyCouponIfUncharged(new SeckillOrderMapper.BatchCouponBind(
                "late-bind", 6054L, 7054L, DISCOUNT, PAY)));
        assertEquals(1, count("seckill_order WHERE coupon_id IS NULL AND pay_amount=80.00"));
    }

    @Test
    void applyCouponReleasesLockWhenOrderBecomesDebitedAndBatchesValidBinds() {
        var couponClient = mock(CouponFeignClient.class);
        when(couponClient.lockCoupon(any(CouponLockRequest.class)))
                .thenAnswer(inv -> R.ok(validLock(inv.getArgument(0, CouponLockRequest.class).getUserCouponId())));
        when(couponClient.unlockCoupon(any(CouponUnlockRequest.class))).thenReturn(R.ok());

        var env = new MockEnvironment()
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.coupon.bind-batches", "true");
        var localPayments = new LocalPayments(paymentTx(env), payments, orders, env, meters);
        var service = orderService(localPayments, couponClient, env);

        insertOpenOrder("debited-race", 6001L, null, TOTAL);
        when(couponClient.lockCoupon(any(CouponLockRequest.class))).thenAnswer(inv -> {
            db.update("UPDATE seckill_order SET status=3 WHERE order_id='debited-race'");
            return R.ok(validLock(7001L));
        });
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.applyCoupon("debited-race", 6001L, 7001L)).getCode());
        verify(couponClient, times(1)).unlockCoupon(any(CouponUnlockRequest.class));

        insertOpenOrder("debited-same", 6002L, null, TOTAL);
        when(couponClient.lockCoupon(any(CouponLockRequest.class))).thenAnswer(inv -> {
            db.update("UPDATE seckill_order SET status=3, coupon_id=7002, discount_amount=10.00, pay_amount=70.00 WHERE order_id='debited-same'");
            return R.ok(validLock(7002L));
        });
        var replayed = service.applyCoupon("debited-same", 6002L, 7002L);
        assertEquals(7002L, replayed.getCouponId());
        verify(couponClient, times(1)).unlockCoupon(any(CouponUnlockRequest.class));

        insertOpenOrder("precheck-charged", 6003L, null, TOTAL);
        db.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES(6003, 'precheck-charged', 80.00, NOW())");
        var unusedClient = mock(CouponFeignClient.class);
        var combinedOnly = orderService(localPayments, unusedClient, env);
        dialect.reset();
        double chargeBefore = sqlRead("charge");
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> combinedOnly.applyCoupon("precheck-charged", 6003L, 7003L)).getCode());
        assertEquals(1, dialect.count());
        assertEquals(0.0, sqlRead("charge") - chargeBefore);
        verifyNoInteractions(unusedClient);

        var requests = new ArrayList<LocalCouponBindBatcher.BindRequest>();
        for (int i = 1; i <= 16; i++) {
            String oid = "bind-batch-" + i;
            long uid = 7000L + i;
            insertOpenOrder(oid, uid, null, TOTAL);
            var order = orders.findOwned(oid, uid);
            requests.add(new LocalCouponBindBatcher.BindRequest(order, uid, validLock(8000L + i)));
        }
        dialect.reset();
        txManager.reset();
        assertTrue(service.tryBindCouponBatch(requests));
        assertEquals(3, dialect.count());
        assertEquals(1, txManager.commits());
        assertEquals(16, count("seckill_order WHERE order_id LIKE 'bind-batch-%' AND coupon_id IS NOT NULL AND pay_amount=70.00"));

        insertOpenOrder("bind-mix-1", 7101L, null, TOTAL);
        insertOpenOrder("bind-mix-2", 7102L, null, TOTAL);
        db.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES(7102, 'bind-mix-2', 80.00, NOW())");
        var mixed = List.of(
                new LocalCouponBindBatcher.BindRequest(orders.findOwned("bind-mix-1", 7101L), 7101L, validLock(8101L)),
                new LocalCouponBindBatcher.BindRequest(orders.findOwned("bind-mix-2", 7102L), 7102L, validLock(8102L)));
        assertFalse(service.tryBindCouponBatch(mixed));
        assertEquals(0, count("seckill_order WHERE order_id LIKE 'bind-mix-%' AND coupon_id IS NOT NULL"));

        var dupCoupon = List.of(
                new LocalCouponBindBatcher.BindRequest(orders.findOwned("bind-mix-1", 7101L), 7101L, validLock(8200L)),
                new LocalCouponBindBatcher.BindRequest(orders.findOwned("bind-mix-2", 7102L), 7102L, validLock(8200L)));
        assertFalse(service.tryBindCouponBatch(dupCoupon));

        var shardedEnv = new MockEnvironment()
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.coupon.bind-batches", "true");
        shardedEnv.setActiveProfiles("sharding");
        var shardedService = orderService(localPayments, unusedClient, shardedEnv);
        assertFalse(shardedService.tryBindCouponBatch(mixed));
        verify(unusedClient, never()).unlockCoupon(any());
    }

    @Test
    void couponBindBatcherHandlesConcurrencyFallbackAndNeverUnlocksOnUnknownFailure() throws Exception {
        var batchCalls = new AtomicInteger();
        var singleCalls = new AtomicInteger();
        var start = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var batcher = new LocalCouponBindBatcher(
                batch -> {
                    batchCalls.incrementAndGet();
                    return batch.stream().noneMatch(req -> req.order().getOrderId().equals("reject-me"));
                },
                true, meters, 5000, 1);

        var pool = Executors.newCachedThreadPool();
        try {
            var first = pool.submit(() -> batcher.bind(
                    sampleBind("lead-1", 1L, 101L),
                    req -> {
                        start.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        singleCalls.incrementAndGet();
                        return "single:" + req.order().getOrderId();
                    },
                    req -> "batch:" + req.order().getOrderId()));
            assertTrue(start.await(3, TimeUnit.SECONDS));

            var f2 = pool.submit(() -> batcher.bind(
                    sampleBind("b-2", 2L, 102L),
                    req -> "single:" + req.order().getOrderId(),
                    req -> "batch:" + req.order().getOrderId()));
            var f3 = pool.submit(() -> batcher.bind(
                    sampleBind("b-3", 3L, 103L),
                    req -> "single:" + req.order().getOrderId(),
                    req -> "batch:" + req.order().getOrderId()));
            while (batcher.queued() < 2) {
                Thread.sleep(2);
            }
            release.countDown();
            assertEquals("single:lead-1", first.get(3, TimeUnit.SECONDS));
            assertEquals("batch:b-2", f2.get(3, TimeUnit.SECONDS));
            assertEquals("batch:b-3", f3.get(3, TimeUnit.SECONDS));
            assertEquals(1, batchCalls.get());
            assertEquals(1, singleCalls.get());
            assertEquals(2.0, meters.get("mall.order.coupon.bind.batched").counter().count());

            var startFallback = new CountDownLatch(1);
            var releaseFallback = new CountDownLatch(1);
            var fallbackFirst = pool.submit(() -> batcher.bind(
                    sampleBind("lead-2", 4L, 104L),
                    req -> {
                        startFallback.countDown();
                        try {
                            assertTrue(releaseFallback.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return "single:" + req.order().getOrderId();
                    },
                    req -> "batch:" + req.order().getOrderId()));
            assertTrue(startFallback.await(3, TimeUnit.SECONDS));
            var fb1 = pool.submit(() -> batcher.bind(
                    sampleBind("ok-5", 5L, 105L),
                    req -> "single:" + req.order().getOrderId(),
                    req -> "batch:" + req.order().getOrderId()));
            var fb2 = pool.submit(() -> batcher.bind(
                    sampleBind("reject-me", 6L, 106L),
                    req -> "single:" + req.order().getOrderId(),
                    req -> "batch:" + req.order().getOrderId()));
            while (batcher.queued() < 2) {
                Thread.sleep(2);
            }
            releaseFallback.countDown();
            assertEquals("single:lead-2", fallbackFirst.get(3, TimeUnit.SECONDS));
            assertEquals("single:ok-5", fb1.get(3, TimeUnit.SECONDS));
            assertEquals("single:reject-me", fb2.get(3, TimeUnit.SECONDS));
            assertEquals(2.0, meters.get("mall.order.coupon.bind.fallback").counter().count());

            var failingBatcher = new LocalCouponBindBatcher(
                    batch -> {
                        throw new IllegalStateException("commit outcome unknown");
                    },
                    true, meters, 5000, 1);
            var startFail = new CountDownLatch(1);
            var releaseFail = new CountDownLatch(1);
            var unlocked = new AtomicInteger();
            var failLead = pool.submit(() -> failingBatcher.bind(
                    sampleBind("lead-3", 7L, 107L),
                    req -> {
                        startFail.countDown();
                        try {
                            assertTrue(releaseFail.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return "single:" + req.order().getOrderId();
                    },
                    req -> "batch:" + req.order().getOrderId()));
            assertTrue(startFail.await(3, TimeUnit.SECONDS));
            var fail1 = pool.submit(() -> failingBatcher.bind(
                    sampleBind("unk-1", 8L, 108L),
                    req -> {
                        unlocked.incrementAndGet();
                        return "single:" + req.order().getOrderId();
                    },
                    req -> "batch:" + req.order().getOrderId()));
            var fail2 = pool.submit(() -> failingBatcher.bind(
                    sampleBind("unk-2", 9L, 109L),
                    req -> {
                        unlocked.incrementAndGet();
                        return "single:" + req.order().getOrderId();
                    },
                    req -> "batch:" + req.order().getOrderId()));
            while (failingBatcher.queued() < 2) {
                Thread.sleep(2);
            }
            releaseFail.countDown();
            assertEquals("single:lead-3", failLead.get(3, TimeUnit.SECONDS));
            assertThrows(Exception.class, () -> fail1.get(3, TimeUnit.SECONDS));
            assertThrows(Exception.class, () -> fail2.get(3, TimeUnit.SECONDS));
            assertEquals(0, unlocked.get());
            assertEquals(2.0, meters.get("mall.order.coupon.bind.failures").counter().count());
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private LocalCouponBindBatcher.BindRequest sampleBind(String orderId, long userId, long couponId) {
        var order = new SeckillOrder();
        order.setOrderId(orderId);
        order.setUserId(userId);
        order.setTotalAmount(TOTAL);
        return new LocalCouponBindBatcher.BindRequest(order, userId, validLock(couponId));
    }

    private double sqlRead(String path) {
        return meters.get("mall.order.payment.sql.reads").tag("path", path).counter().count();
    }

    private int count(String expr) {
        return db.queryForObject("SELECT COUNT(*) FROM " + expr, Integer.class);
    }

    @Test
    void directCouponBindUpdatesInOneStatementAndFallsBackSafelyOnConcurrentChargeOrReplay() {
        var env = new MockEnvironment()
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.coupon.direct-bind", "true");
        var couponClient = mock(CouponFeignClient.class);
        var localPayments = mock(LocalPayments.class);
        when(couponClient.lockCoupon(any())).thenReturn(R.ok(validLock(701L)));
        var service = orderService(localPayments, couponClient, env);
        assertEquals(1.0, meters.get("mall.order.coupon.bind.direct.enabled").gauge().value());

        insertOpenOrder("direct-1", 41L, null, TOTAL);
        dialect.reset();
        var bound = service.applyCoupon("direct-1", 41L, 701L);
        assertEquals(701L, bound.getCouponId());
        assertEquals(PAY, bound.getPayAmount());
        assertEquals(2, dialect.count());
        assertEquals(1.0, meters.get("mall.order.coupon.bind.direct").counter().count());

        var replayed = service.applyCoupon("direct-1", 41L, 701L);
        assertEquals(701L, replayed.getCouponId());

        insertOpenOrder("direct-charged", 42L, null, TOTAL);
        when(couponClient.lockCoupon(any())).thenAnswer(inv -> {
            db.update("INSERT INTO local_channel_charge(user_id, order_id, captured_amount) VALUES(42, 'direct-charged', 80.00)");
            return R.ok(validLock(702L));
        });
        when(localPayments.hasCharge(42L, "direct-charged")).thenReturn(true);
        assertEquals(ResultCode.ORDER_STATUS_INVALID.getCode(),
                assertThrows(BizException.class, () -> service.applyCoupon("direct-charged", 42L, 702L)).getCode());
        verify(couponClient).unlockCoupon(any());
        assertEquals(1.0, meters.get("mall.order.coupon.bind.direct").counter().count());
    }

    @Test
    void cachedActiveFlagCheckVerifiesFirstCaptureAndSkipsRedundantSelectsAfterward() {
        var env = new MockEnvironment()
                .withProperty("mall.order.payment.combined-capture", "true")
                .withProperty("mall.order.payment.cache-active-flag-check", "true");
        var tx = paymentTx(env);
        assertEquals(1.0, meters.get("mall.order.payment.cache_active_flag_check").gauge().value());
        var confirmed = new ConfirmedPayment(PAY, 501L);
        insertOpenOrder("flag-1", 91L, 501L, PAY);
        insertOpenOrder("flag-2", 92L, 501L, PAY);

        dialect.reset();
        assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(91L, "flag-1", confirmed));
        int firstStatements = dialect.count();
        assertEquals(0.0, meters.get("mall.order.payment.active_flag_check_skipped").counter().count());

        dialect.reset();
        assertEquals(PostingAction.PUBLISH, tx.captureForDelivery(92L, "flag-2", confirmed));
        int secondStatements = dialect.count();
        assertEquals(firstStatements - 1, secondStatements);
        assertEquals(1.0, meters.get("mall.order.payment.active_flag_check_skipped").counter().count());
    }
}
