package com.mall.order.config;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.executor.parameter.ParameterHandler;
import org.apache.ibatis.executor.resultset.ResultSetHandler;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.plugin.Invocation;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LocalPaymentSqlMetricsTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withUserConfiguration(LocalPaymentSqlMetrics.class);

    @Test
    void interceptorRequiresExplicitSingleDatabaseObservation() {
        runner.run(context -> assertThat(context).doesNotHaveBean(LocalPaymentSqlMetrics.class));
        var enabled = runner.withPropertyValues("mall.order.db-observation.enabled=true");
        enabled.run(context -> assertThat(context).hasSingleBean(LocalPaymentSqlMetrics.class));
        enabled.withPropertyValues("spring.profiles.active=sharding")
                .run(context -> assertThat(context).doesNotHaveBean(LocalPaymentSqlMetrics.class));
    }

    @Test
    void observesOnlyStatementHandlersWithRegisteredCounters() {
        var registry = new SimpleMeterRegistry();
        try {
            var plugin = new LocalPaymentSqlMetrics(registry);
            var statement = mock(StatementHandler.class);
            assertThat(plugin.plugin(statement)).isNotSameAs(statement).isInstanceOf(StatementHandler.class);
            for (Object handler : List.of(mock(Executor.class), mock(ParameterHandler.class), mock(ResultSetHandler.class))) {
                assertSame(handler, plugin.plugin(handler));
            }
            var unavailable = mock(MeterRegistry.class);
            when(unavailable.counter(anyString())).thenThrow(new IllegalStateException("unavailable"));
            when(unavailable.counter(anyString(), eq("path"), anyString())).thenThrow(new IllegalStateException("unavailable"));
            assertSame(statement, new LocalPaymentSqlMetrics(unavailable).plugin(statement));
        } finally {
            registry.close();
        }
    }

    @Test
    void identificationFailureDoesNotPreventTheQueryOrReplaceItsResult() throws Throwable {
        var handler = mock(StatementHandler.class);
        when(handler.getBoundSql()).thenThrow(new IllegalStateException("recognition"));
        var invocation = mock(Invocation.class);
        var result = new Object();
        when(invocation.getTarget()).thenReturn(handler);
        when(invocation.proceed()).thenReturn(result);

        assertSame(result, new LocalPaymentSqlMetrics(new SimpleMeterRegistry()).intercept(invocation));
        verify(invocation).proceed();
    }

    @Test
    void counterFailurePreservesTheExactQueryFailureWithNoRetry() throws Throwable {
        var registry = mock(MeterRegistry.class);
        var counter = mock(Counter.class);
        when(registry.counter(anyString(), eq("path"), anyString())).thenReturn(counter);
        doThrow(new IllegalStateException("counter")).when(counter).increment();
        var sql = mock(BoundSql.class);
        when(sql.getSql()).thenReturn(LocalPaymentMapper.CONFIRMATION.replace("#{userId}", "?").replace("#{orderId}", "?"));
        var handler = mock(StatementHandler.class);
        when(handler.getBoundSql()).thenReturn(sql);
        var statement = mock(PreparedStatement.class);
        var failure = new SQLException("query");
        when(handler.query(statement, null)).thenThrow(failure);

        var instrumented = (StatementHandler) new LocalPaymentSqlMetrics(registry).plugin(handler);
        assertSame(failure, assertThrows(SQLException.class, () -> instrumented.query(statement, null)));
        verify(counter).increment();
        verify(handler).query(statement, null);
    }

    @Test
    void registrationFailureStillAllowsTheQuery() throws SQLException {
        var registry = mock(MeterRegistry.class);
        when(registry.counter(anyString(), eq("path"), anyString())).thenThrow(new IllegalStateException("registration"));
        var handler = mock(StatementHandler.class);
        var statement = mock(PreparedStatement.class);
        var instrumented = (StatementHandler) new LocalPaymentSqlMetrics(registry).plugin(handler);

        instrumented.query(statement, null);

        verify(handler).query(statement, null);
    }

    @Test
    void exportsTheThreeFixedSqlReadPathsAndIgnoresOtherQueries() throws SQLException {
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            var handler = mock(StatementHandler.class);
            var sql = mock(BoundSql.class);
            when(handler.getBoundSql()).thenReturn(sql);
            var statement = mock(PreparedStatement.class);
            var instrumented = (StatementHandler) new LocalPaymentSqlMetrics(registry).plugin(handler);
            when(sql.getSql()).thenReturn(
                    LocalPaymentMapper.CHANNEL + " WHERE user_id = ? AND order_id = ?",
                    LocalPaymentMapper.MERCHANT + " WHERE user_id = ? AND order_id = ?",
                    LocalPaymentMapper.CONFIRMATION.replace("#{userId}", "?").replace("#{orderId}", "?"),
                    "SELECT 1");
            for (int count = 0; count < 4; count++) {
                instrumented.query(statement, null);
            }
            String metric = "mall_order_payment_sql_reads_total";
            String scraped = registry.scrape(TextFormat.CONTENT_TYPE_004, Set.of(metric));
            assertThat(scraped).contains(metric + "{path=\"charge\",} 1.0", metric + "{path=\"ledger\",} 1.0",
                    metric + "{path=\"combined\",} 1.0");
        } finally {
            registry.close();
        }
    }

    @Test
    void countsActualEligibilityStatementsSeparatelyWithoutCountingNearMatches() throws SQLException {
        var configuration = new MybatisConfiguration();
        configuration.addMapper(LocalPaymentMapper.class);
        var eligibility = configuration.getMappedStatement(LocalPaymentMapper.class.getName() + ".canCaptureBatch");
        var order = new Delivery(234L, "example");
        var smallest = eligibility.getBoundSql(Map.of("orders", Collections.nCopies(2, order), "expectedCount", 2));
        var largest = eligibility.getBoundSql(Map.of("orders", Collections.nCopies(16, order), "expectedCount", 16));
        var nearMatch = mock(BoundSql.class);
        when(nearMatch.getSql()).thenReturn(smallest.getSql() + " AND TRUE");
        var handler = mock(StatementHandler.class);
        when(handler.getBoundSql()).thenReturn(smallest, nearMatch, largest);
        var statement = mock(PreparedStatement.class);
        var failure = new SQLException("eligibility query failed");
        when(handler.query(statement, null)).thenReturn(List.of()).thenReturn(List.of()).thenThrow(failure);
        var registry = new SimpleMeterRegistry();
        try {
            var instrumented = (StatementHandler) new LocalPaymentSqlMetrics(registry).plugin(handler);
            instrumented.query(statement, null);
            instrumented.query(statement, null);
            assertSame(failure, assertThrows(SQLException.class, () -> instrumented.query(statement, null)));

            verify(handler, times(3)).query(statement, null);
            assertEquals(2.0, registry.get("mall.order.payment.capture.eligibility_reads").counter().count());
            for (String path : Set.of("charge", "ledger", "combined")) {
                assertEquals(0.0, registry.get("mall.order.payment.sql.reads").tag("path", path).counter().count());
            }
        } finally {
            registry.close();
        }
    }
}
