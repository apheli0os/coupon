package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.order.config.LocalPaymentSqlMetrics;
import com.mall.order.domain.dto.LocalPayment.Charge;
import com.mall.order.domain.dto.LocalPayment.Ledger;
import com.mall.order.domain.dto.LocalPayment.Reason;
import com.mall.order.domain.dto.LocalPayment.State;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LocalPaymentConfirmationMapperTest {

    private static final String ID = "Payment-a";
    private static final LocalDateTime AT = LocalDateTime.of(2026, 12, 18, 9, 30, 0, 123456000);
    private static final BigDecimal AMOUNT = new BigDecimal("39.20");

    @ParameterizedTest
    @ValueSource(strings = {"missing", "channel", "refunded"})
    void mapsNullableEvidenceAndCountsOneJdbcQueryEvenWhenTheMapperIsCalledTwice(String scenario) throws SQLException {
        var registry = new SimpleMeterRegistry();
        var dataSource = mock(DataSource.class);
        var connection = mock(Connection.class);
        var statement = mock(PreparedStatement.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        var resultSet = rows(scenario);
        when(statement.getResultSet()).thenReturn(resultSet);
        var configuration = new MybatisConfiguration(new Environment("test", new JdbcTransactionFactory(), dataSource));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(LocalPaymentMapper.class);
        configuration.addInterceptor(new LocalPaymentSqlMetrics(registry));

        try (var session = new MybatisSqlSessionFactoryBuilder().build(configuration).openSession()) {
            var mapper = session.getMapper(LocalPaymentMapper.class);
            var evidence = mapper.confirmation(19L, ID);
            if (scenario.equals("missing")) {
                assertNull(evidence);
            } else if (scenario.equals("channel")) {
                assertEquals(new Charge(ID, AMOUNT, AT, null), evidence.charge());
                assertNull(evidence.ledger());
            } else {
                assertEquals(new Charge(ID, AMOUNT, AT, AT.plusSeconds(1)), evidence.charge());
                assertEquals(new Ledger(ID, AMOUNT, AT, AMOUNT, AT.plusSeconds(1), State.REFUNDED, Reason.REQUESTED),
                        evidence.ledger());
            }
            assertEquals(evidence, mapper.confirmation(19L, ID));
        }

        verify(statement).setLong(1, 19L);
        verify(statement).setString(2, ID);
        verify(statement).execute();
        assertEquals(1.0, registry.get("mall.order.payment.sql.reads").tag("path", "combined").counter().count());
        assertEquals(0.0, registry.get("mall.order.payment.sql.reads").tag("path", "charge").counter().count());
        assertEquals(0.0, registry.get("mall.order.payment.sql.reads").tag("path", "ledger").counter().count());
    }

    private static ResultSet rows(String scenario) throws SQLException {
        var rows = mock(ResultSet.class);
        var metadata = mock(ResultSetMetaData.class);
        String[] names = {"channel_order_id", "channel_amount", "captured_at", "channel_refunded_at",
                "ledger_order_id", "ledger_amount", "paid_at", "refunded_amount", "ledger_refunded_at", "state", "reason"};
        when(rows.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnCount()).thenReturn(names.length);
        for (int i = 0; i < names.length; i++) {
            when(metadata.getColumnLabel(i + 1)).thenReturn(names[i]);
        }
        when(rows.next()).thenReturn(!scenario.equals("missing"), false);
        when(rows.getString("channel_order_id")).thenReturn(ID);
        when(rows.getBigDecimal("channel_amount")).thenReturn(AMOUNT);
        when(rows.getObject("captured_at", LocalDateTime.class)).thenReturn(AT);
        if (scenario.equals("refunded")) {
            var refundedAt = AT.plusSeconds(1);
            when(rows.getObject("channel_refunded_at", LocalDateTime.class)).thenReturn(refundedAt);
            when(rows.getString("ledger_order_id")).thenReturn(ID);
            when(rows.getBigDecimal("ledger_amount")).thenReturn(AMOUNT);
            when(rows.getObject("paid_at", LocalDateTime.class)).thenReturn(AT);
            when(rows.getBigDecimal("refunded_amount")).thenReturn(AMOUNT);
            when(rows.getObject("ledger_refunded_at", LocalDateTime.class)).thenReturn(refundedAt);
            when(rows.getString("state")).thenReturn("REFUNDED");
            when(rows.getString("reason")).thenReturn("REQUESTED");
        }
        return rows;
    }
}
