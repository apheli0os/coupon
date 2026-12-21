package com.mall.order.config;

import com.mall.order.domain.dto.LocalPayment;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.job.OrderEventRelay;
import com.mall.order.mapper.LocalPaymentMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPaymentTransactions;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderDbCategory;
import com.mall.order.service.OrderDbConnectionMetrics;
import com.mall.order.service.OrderDbContext;
import com.mall.order.service.OrderDbContext.PaymentPhase;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.prometheus.PrometheusMetricsExportAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.jdbc.DataSourcePoolMetricsAutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.aop.AopAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderDbObservationTest {

    @Test
    void commitPhaseIsCapturedOnBorrowAndNestedScopesAreRestoredAfterErrors() throws Throwable {
        var context = new OrderDbContext();
        var backing = mock(DataSource.class);
        var connection = mock(Connection.class);
        when(backing.getConnection()).thenReturn(connection);
        var failed = new SQLException("unknown batch commit");
        org.mockito.Mockito.doThrow(failed).doNothing().when(connection).commit();
        var registry = new SimpleMeterRegistry();
        var observed = new ObservedOrderDataSource(backing, context, new OrderDbConnectionMetrics(registry));
        var first = context.payment(PaymentPhase.CAPTURE_BATCH, observed::getConnection);
        assertEquals(PaymentPhase.OTHER, context.paymentPhase());
        context.payment(PaymentPhase.APPLY, () -> {
            assertSame(failed, assertThrows(SQLException.class, () -> context.payment(PaymentPhase.REFUND_CHANNEL, () -> {
                first.commit();
                return null;
            })));
            assertEquals(PaymentPhase.APPLY, context.paymentPhase());
            context.run(OrderDbCategory.OUTBOX, () -> assertEquals(PaymentPhase.OTHER, context.paymentPhase()));
            assertEquals(PaymentPhase.APPLY, context.paymentPhase());
            try (var second = observed.getConnection()) {
                second.commit();
            }
            return null;
        });
        first.close();
        assertEquals(OrderDbCategory.OTHER, context.current());
        assertEquals(PaymentPhase.OTHER, context.paymentPhase());
        assertEquals(1, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                .tags("phase", "capture_batch", "outcome", "error").timer().count());
        assertEquals(1, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                .tags("phase", "apply", "outcome", "ok").timer().count());
        assertEquals(0, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                .tags("phase", "refund_channel", "outcome", "error").timer().count());
        verify(connection, times(2)).commit();
    }

    @Test
    void lostCommitResponseIsCountedOnceWithoutRetryOrMaskingTheOriginalFailure() throws SQLException {
        var target = mock(DataSource.class);
        var connection = mock(Connection.class);
        var failure = new SQLException("commit outcome unknown");
        when(target.getConnection()).thenReturn(connection);
        org.mockito.Mockito.doThrow(failure).when(connection).commit();
        var registry = new SimpleMeterRegistry();
        var metrics = new OrderDbConnectionMetrics(registry);
        var observed = new ObservedOrderDataSource(target, new OrderDbContext(), metrics);
        try (var proxy = observed.getConnection()) {
            assertSame(failure, assertThrows(SQLException.class, proxy::commit));
            proxy.rollback();
        }
        verify(connection).commit();
        verify(connection).rollback();
        assertEquals(1L, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                .tags("category", "other", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                .tags("category", "other", "outcome", "ok").timer().count());
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AopAutoConfiguration.class,
                    DataSourceAutoConfiguration.class,
                    DataSourceTransactionManagerAutoConfiguration.class,
                    TransactionAutoConfiguration.class,
                    MetricsAutoConfiguration.class,
                    DataSourcePoolMetricsAutoConfiguration.class,
                    PrometheusMetricsExportAutoConfiguration.class))
            .withUserConfiguration(OrderDbObservationConfig.class);

    private static DataSource fakeBackingDataSource(AtomicBoolean failClose) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    if ("getConnection".equals(method.getName())) {
                        return fakeConnection(failClose);
                    }
                    if ("getLoginTimeout".equals(method.getName())) {
                        return 2;
                    }
                    if ("unwrap".equals(method.getName())) {
                        return proxy;
                    }
                    if ("isWrapperFor".equals(method.getName())) {
                        return false;
                    }
                    return defaultValue(method.getReturnType());
                });
    }

    private static Connection fakeConnection(AtomicBoolean failClose) {
        final boolean[] autoCommit = {true};
        final boolean[] closed = {false};
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "setAutoCommit" -> {
                        autoCommit[0] = (Boolean) args[0];
                        yield null;
                    }
                    case "getAutoCommit" -> autoCommit[0];
                    case "getTransactionIsolation" -> Connection.TRANSACTION_READ_COMMITTED;
                    case "isClosed" -> closed[0];
                    case "close" -> {
                        if (failClose != null && failClose.get()) {
                            throw new SQLException("close failed");
                        }
                        closed[0] = true;
                        yield null;
                    }
                    case "isValid" -> !closed[0];
                    case "createStatement" -> fakeStatement();
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "toString" -> "FakePhysicalConnection";
                    case "unwrap" -> ((Class<?>) args[0]).isInstance(proxy) ? proxy : null;
                    case "isWrapperFor" -> ((Class<?>) args[0]).isInstance(proxy);
                    default -> defaultValue(method.getReturnType());
                });
    }

    private static Statement fakeStatement() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (proxy, method, args) -> defaultValue(method.getReturnType()));
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        return 0;
    }

    @Configuration(proxyBeanMethods = false)
    static class HikariTestConfig {
        @Bean(destroyMethod = "close")
        HikariDataSource dataSource() {
            HikariDataSource ds = new HikariDataSource();
            ds.setPoolName("order-test-pool");
            ds.setMaximumPoolSize(1);
            ds.setMinimumIdle(0);
            ds.setConnectionTimeout(250L);
            ds.setDataSource(fakeBackingDataSource(null));
            return ds;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class NonHikariTestConfig {
        @Bean
        DataSource dataSource() {
            return fakeBackingDataSource(null);
        }
    }

    @Test
    void disabledByDefaultCreatesNoObservationBeansAndKeepsBootMetrics() {
        runner.withUserConfiguration(HikariTestConfig.class).run(context -> {
            DataSource ds = context.getBean(DataSource.class);
            assertInstanceOf(HikariDataSource.class, ds);
            assertFalse(context.containsBean("orderDbConnectionMetrics"));
            assertFalse(context.containsBean("orderDbContext"));
            assertFalse(context.containsBean("orderDbCategoryAspect"));
            try (Connection c = ds.getConnection()) {
                assertNotNull(c);
            }
            PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
            assertEquals(0, registry.find(OrderDbConnectionMetrics.ACQUIRE_METER).meters().size());
            assertNotNull(registry.find("jdbc.connections.max").gauge());
            assertNotNull(registry.find("hikaricp.connections.acquire").timer());
        });
    }

    @Test
    void bootAutoConfigPreservesJdbcAndHikariMetricsAndCountsTransactionOnce() {
        runner.withUserConfiguration(HikariTestConfig.class)
                .withPropertyValues("mall.order.db-observation.enabled=true")
                .run(context -> {
                    DataSource ds = context.getBean(DataSource.class);
                    assertInstanceOf(ObservedOrderDataSource.class, ds);
                    assertTrue(ds.isWrapperFor(HikariDataSource.class));
                    assertEquals("order-test-pool", ds.unwrap(HikariDataSource.class).getPoolName());

                    PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
                    OrderDbContext dbContext = context.getBean(OrderDbContext.class);
                    TransactionTemplate txTemplate = context.getBean(TransactionTemplate.class);
                    assertEquals(1.0, registry.get(OrderDbConnectionMetrics.ACTIVE_METER).gauge().value());

                    dbContext.run(OrderDbCategory.CREATE, () -> txTemplate.executeWithoutResult(status -> {
                        Connection first = DataSourceUtils.getConnection(ds);
                        Connection second = DataSourceUtils.getConnection(ds);
                        assertSame(first, second);
                        try (Statement st = first.createStatement()) {
                            st.execute("SELECT 1");
                        } catch (SQLException ex) {
                            throw new IllegalStateException(ex);
                        }
                    }));
                    assertEquals(OrderDbCategory.OTHER, dbContext.current());

                    dbContext.run(OrderDbCategory.READ, () -> {
                        try (Connection conn = ds.getConnection()) {
                            assertThrows(SQLException.class, () -> dbContext.call(OrderDbCategory.PAY, () -> {
                                ds.getConnection().close();
                                return null;
                            }));
                            assertEquals(OrderDbCategory.READ, dbContext.current());
                            conn.close();
                            conn.close();
                        } catch (Throwable ex) {
                            throw new RuntimeException(ex);
                        }
                    });
                    assertEquals(OrderDbCategory.OTHER, dbContext.current());

                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.ACQUIRE_METER)
                            .tags("category", "create", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                            .tags("category", "create", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                            .tags("category", "create", "outcome", "ok").timer().count());
                    assertEquals(0L, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                            .tags("category", "read", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.ACQUIRE_METER)
                            .tags("category", "read", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                            .tags("category", "read", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.ACQUIRE_METER)
                            .tags("category", "pay", "outcome", "timeout").timer().count());
                    assertEquals(0L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                            .tags("category", "pay", "outcome", "ok").timer().count());

                    assertNotNull(registry.find("jdbc.connections.max").gauge());
                    assertNotNull(registry.find("hikaricp.connections.max").gauge());
                    assertNotNull(registry.find("hikaricp.connections.acquire").timer());

                    String scraped = registry.scrape(TextFormat.CONTENT_TYPE_004, Set.of(
                            "mall_order_db_observation_active",
                            "mall_order_db_connection_acquire_seconds_count",
                            "mall_order_db_connection_acquire_seconds_sum",
                            "mall_order_db_connection_acquire_seconds_bucket",
                            "mall_order_db_connection_hold_seconds_count",
                            "mall_order_db_connection_hold_seconds_sum",
                            "mall_order_db_connection_hold_seconds_bucket"));
                    assertTrue(scraped.contains("mall_order_db_observation_active 1.0"));
                    assertTrue(scraped.contains(
                            "mall_order_db_connection_acquire_seconds_count{category=\"create\",outcome=\"ok\",} 1.0"));
                    assertTrue(scraped.contains(
                            "mall_order_db_connection_hold_seconds_count{category=\"create\",outcome=\"ok\",} 1.0"));
                    assertTrue(scraped.contains(
                            "mall_order_db_connection_hold_seconds_bucket{category=\"create\",outcome=\"ok\",le=\"0.5\",} 1.0"));
                    assertTrue(scraped.contains(
                            "mall_order_db_connection_acquire_seconds_count{category=\"pay\",outcome=\"timeout\",} 1.0"));
                });
    }

    @Test
    void closeFailureRecordsHoldErrorOnceAndDuplicateCloseNeverOvercounts() throws Exception {
        var registry = new SimpleMeterRegistry();
        var metrics = new OrderDbConnectionMetrics(registry);
        var context = new OrderDbContext();
        var failClose = new AtomicBoolean(true);
        var observed = new ObservedOrderDataSource(fakeBackingDataSource(failClose), context, metrics);

        context.run(OrderDbCategory.APPLY, () -> {
            try {
                Connection conn = observed.getConnection();
                assertThrows(SQLException.class, conn::close);
                failClose.set(false);
                conn.close();
            } catch (SQLException ex) {
                throw new RuntimeException(ex);
            }
        });

        assertEquals(1L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                .tags("category", "apply", "outcome", "error").timer().count());
        assertEquals(0L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                .tags("category", "apply", "outcome", "ok").timer().count());
        registry.close();
    }

    @Test
    void shardingProfileAndNonHikariAreSkippedWithoutWrappingOrAspect() {
        runner.withUserConfiguration(HikariTestConfig.class)
                .withPropertyValues("mall.order.db-observation.enabled=true", "spring.profiles.active=sharding")
                .run(context -> {
                    assertInstanceOf(HikariDataSource.class, context.getBean(DataSource.class));
                    assertFalse(context.containsBean("orderDbContext"));
                    assertFalse(context.containsBean("orderDbCategoryAspect"));
                    PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
                    assertEquals(0.0, registry.get(OrderDbConnectionMetrics.ACTIVE_METER).gauge().value());
                });

        runner.withUserConfiguration(NonHikariTestConfig.class)
                .withPropertyValues("mall.order.db-observation.enabled=true")
                .run(context -> {
                    assertFalse(context.getBean(DataSource.class) instanceof ObservedOrderDataSource);
                    PrometheusMeterRegistry registry = context.getBean(PrometheusMeterRegistry.class);
                    assertEquals(0.0, registry.get(OrderDbConnectionMetrics.ACTIVE_METER).gauge().value());
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    void orderEventRelayUsesOutboxScopeOnlyWhenDbContextIsInjected() throws Exception {
        SeckillOrderMapper mapper = mock(SeckillOrderMapper.class);
        KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
        OrderDbContext dbContext = new OrderDbContext();
        AtomicReference<OrderDbCategory> directSeen = new AtomicReference<>();
        AtomicReference<OrderDbCategory> wakeSeen = new AtomicReference<>();
        CountDownLatch wakeLatch = new CountDownLatch(1);
        when(mapper.pendingEvents(anyInt(), any(), any(), anyInt())).thenAnswer(inv -> {
            if ("order-event-relay-wake".equals(Thread.currentThread().getName())) {
                wakeSeen.compareAndSet(null, dbContext.current());
                wakeLatch.countDown();
            } else {
                directSeen.compareAndSet(null, dbContext.current());
            }
            return List.of();
        });

        OrderEventRelay relay = new OrderEventRelay(mapper, kafka, 16, 1);
        try {
            relay.publishPending();
            assertEquals(OrderDbCategory.OTHER, directSeen.get());

            directSeen.set(null);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(relay, "configureDbContext", dbContext);
            relay.publishPending();
            assertEquals(OrderDbCategory.OUTBOX, directSeen.get());
            assertEquals(OrderDbCategory.OTHER, dbContext.current());

            relay.wake();
            assertTrue(wakeLatch.await(3, TimeUnit.SECONDS));
            assertEquals(OrderDbCategory.OUTBOX, wakeSeen.get());
        } finally {
            relay.destroy();
        }
    }

    @Test
    void aspectRunsBeforeSpringTransactionalAndSeparatesPayAndReadCategories() {
        runner.withUserConfiguration(HikariTestConfig.class, TransactionalAspectTestConfig.class)
                .withPropertyValues("mall.order.db-observation.enabled=true")
                .run(context -> {
                    var txBean = context.getBean(LocalPaymentTransactions.class);
                    var localPayments = context.getBean(LocalPayments.class);
                    var registry = context.getBean(PrometheusMeterRegistry.class);
                    var dbContext = context.getBean(OrderDbContext.class);

                    assertThrows(RuntimeException.class, () -> txBean.capture(1L, "ORD-1", null));
                    assertEquals(OrderDbCategory.OTHER, dbContext.current());
                    assertThrows(RuntimeException.class, () -> localPayments.detail("ORD-1", 1L));
                    assertEquals(OrderDbCategory.OTHER, dbContext.current());

                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.ACQUIRE_METER)
                            .tags("category", "pay", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                            .tags("category", "pay", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.ACQUIRE_METER)
                            .tags("category", "read", "outcome", "ok").timer().count());
                    assertEquals(1L, registry.get(OrderDbConnectionMetrics.HOLD_METER)
                            .tags("category", "read", "outcome", "ok").timer().count());
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void confirmationRollbackKeepsCaptureCommittedForRedelivery(boolean observe) {
        runner.withUserConfiguration(HikariTestConfig.class, TransactionalAspectTestConfig.class)
                .withPropertyValues("mall.order.payment.combined-read=true", "mall.order.db-observation.enabled=" + observe)
                .run(context -> {
                    var transactions = context.getBean(LocalPaymentTransactions.class);
                    var orders = context.getBean(SeckillOrderMapper.class);
                    var payments = context.getBean(LocalPaymentMapper.class);
                    var price = new BigDecimal("10.00");
                    var paidAt = LocalDateTime.of(2026, 12, 18, 9, 0);
                    var order = new SeckillOrder();
                    order.setPayTime(paidAt);
                    var completions = new ArrayList<Integer>();
                    var failure = new IllegalStateException("interrupted acknowledgement");
                    doReturn(new SeckillOrderMapper.LockedPaymentOrder(
                            "ORD-1", 1L, 0, price, null, null, true)).when(orders).lockOrderForPayment("ORD-1", 1L);
                    doReturn(order).when(orders).findOwned("ORD-1", 1L);
                    when(orders.pay("ORD-1", 1L)).thenReturn(1);
                    when(payments.capture(1L, "ORD-1", price)).thenAnswer(invocation -> {
                        recordTransactionCompletion(completions);
                        return 1;
                    });
                    when(payments.confirmation(1L, "ORD-1")).thenAnswer(invocation -> {
                        recordTransactionCompletion(completions);
                        return new LocalPayment.ConfirmationRead("ORD-1", price, paidAt, null,
                                null, null, null, null, null, null, null);
                    });
                    when(payments.acknowledge(1L, "ORD-1")).thenThrow(failure).thenReturn(1);

                    transactions.capture(1L, "ORD-1", price);
                    assertSame(failure, assertThrows(IllegalStateException.class,
                            () -> transactions.apply(1L, "ORD-1", LocalPayment.Event.CAPTURE, price)));
                    assertEquals(LocalPayment.State.PAID,
                            transactions.apply(1L, "ORD-1", LocalPayment.Event.CAPTURE, price).state());
                    assertEquals(List.of(TransactionSynchronization.STATUS_COMMITTED, TransactionSynchronization.STATUS_ROLLED_BACK,
                            TransactionSynchronization.STATUS_COMMITTED), completions);
                    verify(payments).capture(1L, "ORD-1", price);
                    verify(payments, times(2)).confirmation(1L, "ORD-1");
                    verify(payments, times(2)).enter(1L, "ORD-1", price, paidAt, LocalPayment.State.PAID, LocalPayment.Reason.SETTLED);
                    var registry = context.getBean(PrometheusMeterRegistry.class);
                    if (observe) {
                        assertEquals(2, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                                .tags("category", "pay", "outcome", "ok").timer().count());
                        for (String phase : List.of("capture", "apply")) {
                            assertEquals(1, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                                    .tags("phase", phase, "outcome", "ok").timer().count());
                            assertEquals(0, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                                    .tags("phase", phase, "outcome", "error").timer().count());
                        }
                        assertEquals(PaymentPhase.OTHER, context.getBean(OrderDbContext.class).paymentPhase());
                    } else {
                        assertTrue(registry.find(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER).meters().isEmpty());
                    }
                });
    }

    @Test
    void payConfirmedClassifiesChannelCaptureAndMerchantApplySeparately() {
        runner.withUserConfiguration(HikariTestConfig.class, TransactionalAspectTestConfig.class)
                .withPropertyValues("mall.order.payment.combined-read=true", "mall.order.db-observation.enabled=true")
                .run(context -> {
                    var paymentsBean = context.getBean(LocalPayments.class);
                    var orders = context.getBean(SeckillOrderMapper.class);
                    var payments = context.getBean(LocalPaymentMapper.class);
                    var price = new BigDecimal("12.30");
                    var paidAt = LocalDateTime.of(2026, 12, 20, 10, 0);
                    var order = new SeckillOrder();
                    order.setPayTime(paidAt);
                    var dbContext = context.getBean(OrderDbContext.class);
                    var phases = new ArrayList<PaymentPhase>();
                    var txCompletions = new ArrayList<Integer>();

                    doReturn(new SeckillOrderMapper.LockedConfirmedOrder(
                            "ORD-CONF", 1L, 0, 501L, new BigDecimal("19.99"), price, null, true))
                            .when(orders).lockConfirmedOrder("ORD-CONF", 1L);
                    doReturn("ORD-CONF").when(orders).payableOrder("ORD-CONF", 1L);
                    doReturn(new SeckillOrderMapper.LockedPaymentOrder(
                            "ORD-CONF", 1L, 0, new BigDecimal("19.99"), price, null, true))
                            .when(orders).lockOrderForPayment("ORD-CONF", 1L);
                    doReturn(order).when(orders).findOwned("ORD-CONF", 1L);
                    when(orders.pay("ORD-CONF", 1L)).thenReturn(1);
                    when(payments.charge(1L, "ORD-CONF")).thenReturn(null);
                    when(payments.capture(1L, "ORD-CONF", price)).thenAnswer(inv -> {
                        phases.add(dbContext.paymentPhase());
                        recordTransactionCompletion(txCompletions);
                        return 1;
                    });
                    when(payments.confirmation(1L, "ORD-CONF")).thenAnswer(inv -> {
                        phases.add(dbContext.paymentPhase());
                        recordTransactionCompletion(txCompletions);
                        return new LocalPayment.ConfirmationRead("ORD-CONF", price, paidAt, null,
                                null, null, null, null, null, null, null);
                    });
                    when(payments.acknowledge(1L, "ORD-CONF")).thenReturn(1);

                    paymentsBean.payConfirmed("ORD-CONF", 1L,
                            new com.mall.order.domain.dto.ConfirmedPayment(price, 501L));

                    assertEquals(List.of(PaymentPhase.CAPTURE, PaymentPhase.APPLY), phases);
                    assertEquals(List.of(TransactionSynchronization.STATUS_COMMITTED,
                            TransactionSynchronization.STATUS_COMMITTED), txCompletions);
                    var registry = context.getBean(PrometheusMeterRegistry.class);
                    assertEquals(2, registry.get(OrderDbConnectionMetrics.COMMIT_METER)
                            .tags("category", "pay", "outcome", "ok").timer().count());
                    assertEquals(1, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                            .tags("phase", "capture", "outcome", "ok").timer().count());
                    assertEquals(1, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                            .tags("phase", "apply", "outcome", "ok").timer().count());
                    assertEquals(0, registry.get(OrderDbConnectionMetrics.PAYMENT_COMMIT_METER)
                            .tags("phase", "other", "outcome", "ok").timer().count());
                });
    }

    private static void recordTransactionCompletion(List<Integer> completions) {
        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCompletion(int status) {
                        completions.add(status);
                    }
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class TransactionalAspectTestConfig {
        @Bean
        SeckillOrderMapper seckillOrderMapper(DataSource ds) {
            SeckillOrderMapper orderMapper = mock(SeckillOrderMapper.class);
            when(orderMapper.lockOrderForPayment("ORD-1", 1L)).thenAnswer(inv -> {
                DataSourceUtils.getConnection(ds);
                throw new IllegalStateException("simulated pay failure");
            });
            when(orderMapper.findOwned("ORD-1", 1L)).thenAnswer(inv -> {
                Connection c = DataSourceUtils.getConnection(ds);
                DataSourceUtils.releaseConnection(c, ds);
                return null;
            });
            return orderMapper;
        }

        @Bean
        LocalPaymentMapper localPaymentMapper() {
            return mock(LocalPaymentMapper.class);
        }

        @Bean
        LocalPaymentTransactions localPaymentTransactions(SeckillOrderMapper orderMapper, LocalPaymentMapper paymentMapper,
                                                          Environment environment, MeterRegistry registry) {
            return new LocalPaymentTransactions(orderMapper, paymentMapper, environment, registry);
        }

        @Bean
        LocalPayments localPayments(LocalPaymentTransactions tx, LocalPaymentMapper paymentMapper,
                                    SeckillOrderMapper orderMapper, Environment environment, MeterRegistry registry) {
            return new LocalPayments(tx, paymentMapper, orderMapper, environment, registry);
        }
    }
}
