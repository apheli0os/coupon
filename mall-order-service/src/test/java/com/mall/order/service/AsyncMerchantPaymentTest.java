package com.mall.order.service;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.exception.BizException;
import com.mall.common.message.PaymentCapturedMessage;
import com.mall.order.consumer.PaymentCapturedConsumer;
import com.mall.order.domain.dto.ConfirmedPayment;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.dto.LocalPayment.MerchantStatus;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class AsyncMerchantPaymentTest {
    private static final ConfirmedPayment PRICE = new ConfirmedPayment(new BigDecimal("12.30"), 99L);
    private static final Delivery FIRST = new Delivery(7, "first");
    private static final Delivery SECOND = new Delivery(6, "second");
    private final SingleConnectionDataSource source =
            new SingleConnectionDataSource("jdbc:h2:mem:;MODE=MySQL;DATABASE_TO_UPPER=false", "sa", "", true);
    private final JdbcTemplate db = new JdbcTemplate(source);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final PaymentCapturePublisher publisher = mock(PaymentCapturePublisher.class);
    private LocalPaymentTransactions tx;
    private LocalPayments checkout;
    private LocalPaymentMapper mapper;
    private SeckillOrderMapper orders;
    private final TestDialect dialect = new TestDialect();

    @Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
    public static class TestDialect implements Interceptor {
        private int statements;

        @Override
        public Object intercept(Invocation call) throws Throwable {
            statements++;
            var bound = ((StatementHandler) call.getTarget()).getBoundSql();
            String sql = bound.getSql().replace("DATE_SUB(NOW(), INTERVAL 15 MINUTE)", "DATEADD('MINUTE',-15,NOW())")
                    .replace(" FORCE INDEX (PRIMARY)", "").replace(" AS BINARY)", " AS VARBINARY)")
                    .replace("NOW(6) + INTERVAL 5 SECOND", "DATEADD('SECOND',5,NOW(6))")
                    .replace("NOW(6) + INTERVAL 30 SECOND", "DATEADD('SECOND',30,NOW(6))");
            SystemMetaObject.forObject(bound).setValue("sql", sql);
            return call.proceed();
        }
    }

    @BeforeEach
    void setup() {
        db.execute("""
                CREATE TABLE seckill_order(order_id VARCHAR(64) PRIMARY KEY, user_id BIGINT, status INT DEFAULT 0,
                    coupon_id BIGINT, total_amount DECIMAL(12,2), pay_amount DECIMAL(12,2), discount_amount DECIMAL(12,2),
                    pay_time TIMESTAMP,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP, event_flags INT DEFAULT 0, stock_restored INT DEFAULT 0,
                    active_flag INT GENERATED ALWAYS AS (CASE WHEN status IN (0,1,3) THEN 1 ELSE NULL END))
                """);
        db.execute("""
                CREATE TABLE local_channel_charge(user_id BIGINT,order_id VARCHAR(64),captured_amount DECIMAL(12,2),
                    captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,refunded_at TIMESTAMP,next_attempt TIMESTAMP,
                    PRIMARY KEY(user_id,order_id))
                """);
        db.execute("""
                CREATE TABLE order_payment_ledger(user_id BIGINT,order_id VARCHAR(64),captured_amount DECIMAL(12,2),
                    paid_at TIMESTAMP,refunded_amount DECIMAL(12,2) DEFAULT 0,refunded_at TIMESTAMP,
                    state VARCHAR(32),reason VARCHAR(32),refund_notify_at TIMESTAMP,PRIMARY KEY(user_id,order_id))
                """);
        db.update("""
                INSERT INTO seckill_order(order_id,user_id,coupon_id,total_amount,pay_amount)
                VALUES('first',7,99,15,12.30),('second',6,99,15,12.30)
                """);
        var cfg = new MybatisConfiguration(new Environment("merchant", new SpringManagedTransactionFactory(), source));
        cfg.setMapUnderscoreToCamelCase(true);
        cfg.addMapper(SeckillOrderMapper.class);
        cfg.addMapper(LocalPaymentMapper.class);
        cfg.addInterceptor(dialect);
        var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(cfg));
        orders = session.getMapper(SeckillOrderMapper.class);
        mapper = session.getMapper(LocalPaymentMapper.class);
        var env = new MockEnvironment();
        tx = transactions(env);
        checkout = new LocalPayments(tx, mapper, orders, env, meters);
        checkout.enableAsyncPosting(publisher);
    }

    private LocalPaymentTransactions transactions(MockEnvironment env) {
        return transactions(env, null);
    }

    private LocalPaymentTransactions transactions(MockEnvironment env, MerchantPostingObserver observer) {
        var service = new LocalPaymentTransactions(orders, mapper, env, meters);
        service.attachObserver(observer);
        var proxy = new ProxyFactory(service);
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(new DataSourceTransactionManager(source));
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        proxy.addAdvice(advice);
        return (LocalPaymentTransactions) proxy.getProxy();
    }

    private LocalPaymentTransactions merchant(boolean bulk) {
        return transactions(new MockEnvironment().withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.payment.merchant-bulk-sql", Boolean.toString(bulk)));
    }

    private List<Delivery> fresh(int size, int offset) {
        var rows = new ArrayList<Delivery>();
        for (int i = 1; i <= size; i++) {
            long user = offset + i;
            String id = "merchant-" + user;
            BigDecimal amount = BigDecimal.valueOf(300 + i, 2);
            db.update("""
                    INSERT INTO seckill_order(order_id,user_id,coupon_id,total_amount,pay_amount,event_flags)
                    VALUES(?,?,?,20,?,1)
                    """, id, user, user, amount);
            tx.captureForDelivery(user, id, new ConfirmedPayment(amount, user));
            db.update("UPDATE local_channel_charge SET captured_at=DATEADD('SECOND',?,CURRENT_TIMESTAMP) WHERE user_id=?",
                    i, user);
            rows.add(new Delivery(user, id));
        }
        Collections.reverse(rows);
        return rows;
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8, 16})
    void compareStatementCountForMerchantPosting(int size) {
        var baseline = merchant(false);
        var optimized = merchant(true);
        var ordinary = fresh(size, 100);
        var batched = fresh(size, 200);
        dialect.statements = 0;
        assertEquals(size, baseline.postCapturedBatch(ordinary));
        assertEquals(5 * size, dialect.statements);
        dialect.statements = 0;
        assertEquals(size, optimized.postCapturedBatch(batched));
        assertEquals(5, dialect.statements);
        assertEquals(0, optimized.postCapturedBatch(batched));
        assertEquals(size == 1 ? 0 : 1, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
        assertEquals(size == 1 ? 0 : size, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(2 * size, count("""
                seckill_order o JOIN local_channel_charge c ON o.user_id=c.user_id AND o.order_id=c.order_id
                JOIN order_payment_ledger l ON l.user_id=o.user_id AND l.order_id=o.order_id
                WHERE o.status=1 AND o.event_flags=3 AND l.state='PAID' AND l.reason='SETTLED'
                  AND o.pay_amount=c.captured_amount AND l.captured_amount=o.pay_amount
                  AND o.pay_time=c.captured_at AND l.paid_at=c.captured_at AND c.next_attempt IS NULL
                """));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 3, 8, 9, 10})
    void mixedReplayOnlyPostsTheLockedPendingSubset(int replayed) {
        var bulk = merchant(true);
        var rows = fresh(10, 700);
        if (replayed > 0) {
            assertEquals(replayed, bulk.postCapturedBatch(rows.subList(0, replayed)));
        }
        dialect.statements = 0;
        assertEquals(10 - replayed, bulk.postCapturedBatch(rows));
        assertEquals(replayed == 10 ? 1 : 5, dialect.statements);
        dialect.statements = 0;
        assertEquals(0, bulk.postCapturedBatch(rows));
        assertEquals(1, dialect.statements);
        assertEquals(10, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(10, count("seckill_order WHERE status=1 AND event_flags=3"));
        assertEquals(10, count("local_channel_charge WHERE next_attempt IS NULL"));
        int pending = 10 - replayed;
        int batchedOrders = (replayed > 1 ? replayed : 0) + (pending > 1 ? pending : 0);
        int batches = (replayed > 1 ? 1 : 0) + (pending > 1 ? 1 : 0);
        assertEquals(batchedOrders, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(batches, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
    }

    @Test
    void mixedReplayWithConflictingAmountFallsBackBeforeAnyBulkWrite() {
        var rows = fresh(4, 1000);
        var bulk = merchant(true);
        assertEquals(1, bulk.postCapturedBatch(rows.subList(0, 1)));
        db.update("UPDATE local_channel_charge SET captured_amount=1 WHERE user_id=1002");
        assertEquals(2, bulk.postCapturedBatch(rows));
        assertEquals(3, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(1, count("order_payment_ledger WHERE user_id=1002 AND state='REFUND_PENDING'"));
        assertEquals(1, count("seckill_order WHERE user_id=1002 AND status=2 AND event_flags=5"));
        assertEquals(0, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(0, bulk.postCapturedBatch(rows));
        assertEquals(4, count("order_payment_ledger"));
    }

    @Test
    void mixedReplayPreservesCommittedRowsAndRollsBackThePendingSubset() {
        var rows = fresh(4, 900);
        var bulk = merchant(true);
        assertEquals(1, bulk.postCapturedBatch(rows.subList(0, 1)));
        db.update("UPDATE seckill_order SET event_flags=0 WHERE user_id=904");
        db.execute("ALTER TABLE local_channel_charge ADD CONSTRAINT keep_retry CHECK(user_id<>902 OR next_attempt IS NOT NULL)");
        assertThrows(RuntimeException.class, () -> bulk.postCapturedBatch(rows));
        assertEquals(1, count("seckill_order WHERE user_id=904 AND status=1 AND event_flags=0"));
        assertEquals(1, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(3, count("seckill_order WHERE status=3 AND event_flags=1"));
        assertEquals(3, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        db.execute("ALTER TABLE local_channel_charge DROP CONSTRAINT keep_retry");
        assertEquals(3, bulk.postCapturedBatch(rows));
        assertEquals(1, count("seckill_order WHERE user_id=904 AND status=1 AND event_flags=0"));
        assertEquals(4, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(3, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
    }

    @Test
    void bulkPostingFallsBackForReplaysWrongOwnerReversalsAndPriceConflicts() {
        var rows = fresh(5, 300);
        var bulk = merchant(true);
        assertEquals(1, bulk.postCapturedBatch(List.of(rows.get(0))));
        db.update("UPDATE local_channel_charge SET refunded_at=NOW() WHERE user_id=302");
        db.update("UPDATE local_channel_charge SET captured_amount=0 WHERE user_id=303");
        var mixed = new ArrayList<>(rows);
        mixed.set(1, new Delivery(999, rows.get(1).orderId()));
        mixed.add(rows.get(4));
        assertEquals(1, bulk.postCapturedBatch(mixed));
        assertEquals(1, count("seckill_order WHERE user_id=304 AND status=3"));
        assertEquals(1, bulk.postCapturedBatch(rows));
        assertEquals(3, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(1, count("order_payment_ledger WHERE state='REFUNDED'"));
        assertEquals(1, count("order_payment_ledger WHERE state='REFUND_PENDING'"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void actualCallbacksObserveTheTransactionBoundaryEvenWhenTheListenerPrecedesAck() throws Exception {
        var points = new ConcurrentHashMap<MerchantPostingObserver.Point, Boolean>();
        var ack = new CountDownLatch(1);
        MerchantPostingObserver observer = (delivery, point, at) -> {
            if (delivery.equals(FIRST)) {
                points.put(point, TransactionSynchronizationManager.isActualTransactionActive());
                if (point == MerchantPostingObserver.Point.BROKER_ACK) {
                    ack.countDown();
                }
            }
        };
        var env = new MockEnvironment();
        var service = transactions(env, observer);
        var receiver = new PaymentCapturedConsumer(service, env, meters, 1, observer);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        var event = new PaymentCapturedMessage(7, "first");
        when(kafka.send(PaymentCapturedMessage.TOPIC, "first", event)).thenAnswer(invocation -> {
            receiver.consume(List.of(new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, 0, "first", event)));
            return CompletableFuture.completedFuture(null);
        });
        var sender = new PaymentCapturePublisher(kafka, meters);
        try {
            sender.attachObserver(observer);
            var client = new LocalPayments(service, mapper, orders, env, meters);
            client.enableAsyncPosting(sender);
            assertEquals(MerchantStatus.PENDING, client.payWithReceipt("first", 7, PRICE).merchantStatus());
            assertTrue(ack.await(5, TimeUnit.SECONDS));
            assertEquals(MerchantPostingObserver.Point.values().length, points.size());
            for (var point : MerchantPostingObserver.Point.values()) {
                boolean transactional = point == MerchantPostingObserver.Point.BODY_BEGIN
                        || point == MerchantPostingObserver.Point.BODY_END;
                assertEquals(transactional, points.get(point), point.name());
            }
            assertEquals(1, count("order_payment_ledger WHERE state='PAID'"));
        } finally {
            sender.stop();
        }
    }

    @Test
    void bulkValidationRejectsUnmatchedChargesBeforeWritingAnySharedUpdate() {
        var rows = fresh(3, 500);
        var bulk = merchant(true);
        db.update("UPDATE local_channel_charge SET captured_amount=1 WHERE user_id=502");
        assertEquals(2, bulk.postCapturedBatch(rows));
        assertEquals(1, count("order_payment_ledger WHERE user_id=502 AND state='REFUND_PENDING'"));
        assertEquals(2, count("seckill_order WHERE status=1 AND event_flags=3"));
        assertEquals(1, count("seckill_order WHERE user_id=502 AND status=2 AND event_flags=5"));
    }

    @Test
    void bulkPostingRollsBackIfTheLastWriteFails() {
        var rows = fresh(4, 400);
        var bulk = merchant(true);
        db.execute("ALTER TABLE local_channel_charge ADD CONSTRAINT must_retry CHECK(user_id<>403 OR next_attempt IS NOT NULL)");
        dialect.statements = 0;
        assertThrows(RuntimeException.class, () -> bulk.postCapturedBatch(rows));
        assertEquals(5, dialect.statements);
        assertEquals(0, count("order_payment_ledger"));
        assertEquals(4, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(4, count("seckill_order WHERE status=3 AND event_flags=1"));
        assertEquals(0, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        db.execute("ALTER TABLE local_channel_charge DROP CONSTRAINT must_retry");
        assertEquals(4, bulk.postCapturedBatch(rows));
        assertEquals(0, bulk.postCapturedBatch(rows));
        assertEquals(4, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
    }

    @Test
    void shardingUsesTheOriginalPathAndRejectsMixedDatabaseCallsBeforeSql() {
        var rows = fresh(5, 800);
        var env = new MockEnvironment().withProperty("mall.order.payment.merchant-bulk-sql", "true");
        env.setActiveProfiles("sharding");
        var sharded = transactions(env);
        dialect.statements = 0;
        assertThrows(IllegalArgumentException.class, () -> sharded.postCapturedBatch(rows));
        assertEquals(0, dialect.statements);
        assertEquals(2, sharded.postCapturedBatch(rows.subList(0, 2)));
        assertEquals(12, dialect.statements);
    }

    @AfterEach
    void close() {
        meters.close();
        source.destroy();
    }

    @Test
    void expiryBeforeCaptureAndStalePricesDoNotCharge() {
        assertThrows(BizException.class, () -> checkout.payWithReceipt("first", 7,
                new ConfirmedPayment(BigDecimal.ONE.setScale(2), 99L)));
        db.update("UPDATE seckill_order SET create_time=DATEADD('HOUR',-1,NOW())");
        assertThrows(BizException.class, () -> checkout.payWithReceipt("first", 7, PRICE));
        assertEquals(1, orders.cancelExpired("first", 7));
        assertEquals(0, count("local_channel_charge"));
        verifyNoInteractions(publisher);
    }

    @Test
    void postingAfterExpiryPreservesTheCapturedPriceAndOnlyWakesPaidEventOnce() {
        doAnswer(call -> {
            assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
            assertEquals(3, orders.paymentStatus("first", 7));
            return null;
        }).when(publisher).publish(FIRST);
        assertEquals(MerchantStatus.PENDING, checkout.payWithReceipt("first", 7, PRICE).merchantStatus());
        db.update("UPDATE seckill_order SET create_time=DATEADD('HOUR',-1,NOW())");
        assertEquals(0, orders.cancelExpired("first", 7));
        assertEquals(0, orders.cancel("first", 7));
        assertEquals(0, orders.applyCoupon("first", 7L, 33L, BigDecimal.ONE, BigDecimal.ONE));
        assertEquals(MerchantStatus.PENDING, checkout.payWithReceipt("first", 7, PRICE).merchantStatus());
        verify(publisher, times(1)).publish(FIRST);
        assertThrows(BizException.class, () -> checkout.payWithReceipt("first", 7,
                new ConfirmedPayment(PRICE.payAmount(), 44L)));
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, count("order_payment_ledger"));
        assertEquals(1, tx.postCapturedBatch(List.of(FIRST)));
        assertEquals(0, tx.postCapturedBatch(List.of(FIRST)));
        assertEquals(MerchantStatus.PAID, checkout.payWithReceipt("first", 7, PRICE).merchantStatus());
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NULL"));
        assertEquals(1, count("order_payment_ledger WHERE state='PAID' AND captured_amount=12.30"));
        assertEquals(1, count("seckill_order WHERE status=1 AND event_flags=2 AND pay_time="
                + "(SELECT captured_at FROM local_channel_charge WHERE order_id='first')"));
    }

    @Test
    void recoveryUsesTheDurableDeadlineEvenAfterProcessLossAndNeverAcknowledgesTheKafkaSend() {
        assertEquals(LocalPaymentTransactions.PostingAction.PUBLISH, tx.captureForDelivery(7, "first", PRICE));
        assertEquals(MerchantStatus.PENDING, checkout.payWithReceipt("first", 7, PRICE).merchantStatus());
        verifyNoInteractions(publisher);
        doAnswer(call -> {
            if (call.getArgument(1, java.util.function.BooleanSupplier.class).getAsBoolean()) {
                publisher.publish(call.getArgument(0, Delivery.class));
            }
            return null;
        }).when(publisher).republish(org.mockito.ArgumentMatchers.eq(FIRST), org.mockito.ArgumentMatchers.any());
        db.update("UPDATE local_channel_charge SET next_attempt=DATEADD('SECOND',-1,NOW())");
        assertTrue(checkout.republishIfPending(FIRST));
        assertTrue(checkout.republishIfPending(FIRST));
        verify(publisher, times(1)).publish(FIRST);
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, tx.postCapturedBatch(List.of(new Delivery(999, "first"))));
        assertEquals(0, count("order_payment_ledger"));
        assertEquals(1, tx.postCapturedBatch(List.of(FIRST)));
        assertFalse(checkout.republishIfPending(FIRST));
    }

    @Test
    void missingChargeIsIsolatedAfterRollbackAndTheNeighbourPostsOnce() {
        tx.captureForDelivery(7, "first", PRICE);
        tx.captureForDelivery(6, "second", PRICE);
        db.update("DELETE FROM local_channel_charge WHERE user_id=7");
        var receiver = new PaymentCapturedConsumer(tx, new MockEnvironment(), meters, 8, null, publisher);
        var first = new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 1, 3L, "first", new PaymentCapturedMessage(7, "first"));
        var second = new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 1, 4L, "second", new PaymentCapturedMessage(6, "second"));
        receiver.consume(List.of(first, second));
        verify(publisher).quarantine(new PaymentCapturedMessage.Rejected(
                PaymentCapturedMessage.TOPIC, 1, 3L, "PENDING_EVIDENCE_CONFLICT", 7L, "first"));
        assertEquals(1, count("seckill_order WHERE user_id=7 AND status=3 AND event_flags=0"));
        assertEquals(1, count("order_payment_ledger WHERE user_id=6 AND state='PAID'"));
        assertEquals(0, count("order_payment_ledger WHERE user_id=7"));
        db.update("INSERT INTO local_channel_charge(user_id,order_id,captured_amount,next_attempt) VALUES(7,'first',12.30,NOW())");
        receiver.consume(List.of(first, second));
        assertEquals(2, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(2, count("seckill_order WHERE status=1 AND event_flags=2"));
    }

    @Test
    void disablingTheFeatureDrainsOutstandingCapturesWithoutChargingAgain() {
        checkout.payWithReceipt("first", 7, PRICE);
        db.update("UPDATE seckill_order SET create_time=DATEADD('HOUR',-1,NOW()) WHERE user_id=7");
        db.update("UPDATE local_channel_charge SET next_attempt=DATEADD('SECOND',-1,NOW())");
        var synchronous = new LocalPayments(tx, mapper, orders, new MockEnvironment(), meters);
        new com.mall.order.job.LocalPaymentDeliveryJob(mapper, synchronous, meters).retryDue();
        assertEquals(1, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NULL"));
        assertEquals(1, count("seckill_order WHERE status=1 AND event_flags=2"));
        assertEquals(0, tx.postCapturedBatch(List.of(FIRST)));
        assertEquals(MerchantStatus.PAID, synchronous.payWithReceipt("second", 6, PRICE).merchantStatus());
        assertEquals(2, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(2, count("local_channel_charge"));
    }

    @Test
    void missingActivationGuardOrFailedChargeRollsBackTheOrderTransition() {
        db.execute("ALTER TABLE seckill_order DROP COLUMN active_flag");
        db.execute("ALTER TABLE seckill_order ADD active_flag INT DEFAULT NULL");
        assertThrows(IllegalStateException.class, () -> checkout.payWithReceipt("first", 7, PRICE));
        db.update("UPDATE seckill_order SET active_flag=1");
        db.execute("ALTER TABLE local_channel_charge ADD CONSTRAINT fail_charge CHECK (captured_amount<1)");
        assertThrows(RuntimeException.class, () -> checkout.payWithReceipt("first", 7, PRICE));
        assertEquals(2, count("seckill_order WHERE status=0"));
        assertEquals(0, count("local_channel_charge"));
        verifyNoInteractions(publisher);
    }

    @Test
    void failedSecondLedgerRollsBackBothMerchantPostingsAndKeepsBothRecoveryTasks() {
        checkout.payWithReceipt("first", 7, PRICE);
        checkout.payWithReceipt("second", 6, PRICE);
        db.execute("ALTER TABLE order_payment_ledger ADD CONSTRAINT fail_post CHECK (user_id<>6)");
        assertThrows(RuntimeException.class, () -> tx.postCapturedBatch(List.of(FIRST, SECOND)));
        assertEquals(2, count("seckill_order WHERE status=3 AND event_flags=0"));
        assertEquals(2, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
        assertEquals(0, count("order_payment_ledger"));
        assertEquals(1, tx.postCapturedBatch(List.of(FIRST)));
        db.execute("ALTER TABLE order_payment_ledger DROP CONSTRAINT fail_post");
        assertEquals(1, tx.postCapturedBatch(List.of(FIRST, SECOND)));
        assertEquals(2, count("order_payment_ledger WHERE state='PAID'"));
        assertEquals(2, count("seckill_order WHERE status=1 AND event_flags=2"));
    }

    @Test
    void reversalAndMismatchedAmountNeverPublishAPaidEvent() {
        tx.captureForDelivery(7, "first", PRICE);
        tx.captureForDelivery(6, "second", PRICE);
        db.update("UPDATE local_channel_charge SET refunded_at=NOW() WHERE user_id=7");
        db.update("UPDATE local_channel_charge SET captured_amount=1 WHERE user_id=6");
        assertEquals(0, tx.postCapturedBatch(List.of(FIRST, SECOND)));
        assertEquals(2, count("seckill_order WHERE status=2 AND event_flags=4"));
        assertEquals(1, count("order_payment_ledger WHERE state='REFUNDED' AND reason='CHANNEL_REVERSED'"));
        assertEquals(1, count("order_payment_ledger WHERE state='REFUND_PENDING' AND reason='AMOUNT_MISMATCH'"));
        assertEquals(1, count("local_channel_charge WHERE next_attempt IS NOT NULL"));
    }

    private static MockEnvironment wideMerchantEnv() {
        return new MockEnvironment()
                .withProperty("mall.order.payment.combined-read", "true")
                .withProperty("mall.order.payment.async-posting", "true")
                .withProperty("mall.order.payment.merchant-bulk-sql", "true")
                .withProperty("mall.order.payment.merchant-batch-size", "32");
    }

    private void rejectWideMerchant(MockEnvironment env, int consumerBatchSize) {
        assertThrows(IllegalArgumentException.class, () -> new LocalPaymentTransactions(orders, mapper, env, meters));
        assertThrows(IllegalArgumentException.class,
                () -> new PaymentCapturedConsumer(tx, env, meters, consumerBatchSize, null, publisher));
    }

    @Test
    void wideMerchantLimitRequiresSingleDatabaseAsyncPostingAndBulkSqlAtBothEntrypoints() {
        var base = new MockEnvironment();
        assertEquals(16, LocalPaymentTransactions.configuredMerchantBatchLimit(base));
        assertThrows(IllegalArgumentException.class, () -> tx.postCapturedBatch(fresh(17, 1100)));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, base, meters, 0));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, base, meters, 17));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, base, meters, 32));
        assertEquals(16, LocalPaymentTransactions.configuredMerchantBatchLimit(
                base.withProperty("mall.order.payment.merchant-batch-size", "01")));
        for (String malformed : List.of("", "0", "17", "31", "33", "032", " 32", "32.0", "wide")) {
            rejectWideMerchant(wideMerchantEnv().withProperty("mall.order.payment.merchant-batch-size", malformed), 16);
        }
        for (String option : List.of("async-posting", "merchant-bulk-sql")) {
            rejectWideMerchant(wideMerchantEnv().withProperty("mall.order.payment." + option, "false"), 32);
            rejectWideMerchant(wideMerchantEnv().withProperty("mall.order.payment." + option, "1"), 32);
        }
        var sharded = wideMerchantEnv();
        sharded.setActiveProfiles("sharding");
        rejectWideMerchant(sharded, 32);

        var valid = wideMerchantEnv();
        assertEquals(32, LocalPaymentTransactions.configuredMerchantBatchLimit(valid));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, valid, meters, 17));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, valid, meters, 31));
        assertThrows(IllegalArgumentException.class, () -> new PaymentCapturedConsumer(tx, valid, meters, 33));
        var registry = new SimpleMeterRegistry();
        try {
            var wideTx = new LocalPaymentTransactions(orders, mapper, valid, registry);
            new PaymentCapturedConsumer(wideTx, valid, registry, 32, null, publisher);
            assertEquals(32, registry.get("mall.order.payment.merchant.batch.limit").gauge().value());
            assertEquals(0, registry.get("mall.order.payment.merchant.large.batches").counter().count());
            assertEquals(0, registry.get("mall.order.payment.merchant.large.rows").counter().count());
        } finally {
            registry.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {17, 32})
    void wideMerchantBatchPostsInFiveStatementsAndCountsLargeOnlyAboveSixteen(int size) {
        var wide = transactions(wideMerchantEnv());
        var rows = fresh(size, 1200);
        dialect.statements = 0;
        assertEquals(size, wide.postCapturedBatch(rows));
        assertEquals(5, dialect.statements);
        dialect.statements = 0;
        assertEquals(0, wide.postCapturedBatch(rows));
        assertEquals(1, dialect.statements);
        assertEquals(1, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
        assertEquals(size, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(1, meters.get("mall.order.payment.merchant.large.batches").counter().count());
        assertEquals(size, meters.get("mall.order.payment.merchant.large.rows").counter().count());
        assertEquals(size, count("order_payment_ledger WHERE state='PAID'"));
        assertThrows(IllegalArgumentException.class, () -> wide.postCapturedBatch(fresh(33, 1300)));
    }

    @Test
    void wideMerchantMixedReplayFailureAndConsumerDeliveryKeepExactLargeCounts() {
        var env = wideMerchantEnv();
        var wide = transactions(env);
        var rows = fresh(32, 1400);
        assertEquals(16, wide.postCapturedBatch(rows.subList(0, 16)));
        assertEquals(16, wide.postCapturedBatch(rows));
        assertEquals(2, meters.get("mall.order.payment.merchant.bulk.batches").counter().count());
        assertEquals(32, meters.get("mall.order.payment.merchant.bulk.orders").counter().count());
        assertEquals(0, meters.get("mall.order.payment.merchant.large.batches").counter().count());
        assertEquals(0, meters.get("mall.order.payment.merchant.large.rows").counter().count());

        var retryRows = fresh(20, 1500);
        db.execute("ALTER TABLE local_channel_charge ADD CONSTRAINT keep_wide CHECK(user_id<>1510 OR next_attempt IS NOT NULL)");
        assertThrows(RuntimeException.class, () -> wide.postCapturedBatch(retryRows));
        assertEquals(0, meters.get("mall.order.payment.merchant.large.batches").counter().count());
        assertEquals(0, meters.get("mall.order.payment.merchant.large.rows").counter().count());
        assertEquals(20, count("seckill_order WHERE user_id BETWEEN 1501 AND 1520 AND status=3"));
        db.execute("ALTER TABLE local_channel_charge DROP CONSTRAINT keep_wide");
        assertEquals(20, wide.postCapturedBatch(retryRows));
        assertEquals(1, meters.get("mall.order.payment.merchant.large.batches").counter().count());
        assertEquals(20, meters.get("mall.order.payment.merchant.large.rows").counter().count());

        var consumerRows = fresh(32, 1600);
        var receiver = new PaymentCapturedConsumer(wide, env, meters, 32, null, publisher);
        var records = new ArrayList<ConsumerRecord<String, PaymentCapturedMessage>>(32);
        for (int i = 0; i < consumerRows.size(); i++) {
            var item = consumerRows.get(i);
            records.add(new ConsumerRecord<>(PaymentCapturedMessage.TOPIC, 0, i, item.orderId(),
                    new PaymentCapturedMessage(item.userId(), item.orderId())));
        }
        receiver.consume(records);
        receiver.consume(records);
        assertEquals(2, meters.get("mall.order.payment.merchant.large.batches").counter().count());
        assertEquals(52, meters.get("mall.order.payment.merchant.large.rows").counter().count());
        assertEquals(84, count("order_payment_ledger WHERE state='PAID'"));
    }

    private int count(String table) {
        return db.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
    }
}
