package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LocalPaymentCaptureCombinedMapperTest {

    private static final long USER = 19L;
    private static final String ID = "Payment-a";
    private static final BigDecimal AMOUNT = new BigDecimal("39.20");
    private static final String EXPECTED_SQL =
            "INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) "
                    + "SELECT user_id, order_id, ?, NOW(6) + INTERVAL 5 SECOND "
                    + "FROM seckill_order FORCE INDEX (PRIMARY) "
                    + "WHERE order_id = ? AND user_id = ? "
                    + "AND CAST(order_id AS BINARY) = CAST(? AS BINARY) "
                    + "AND status = 0 AND create_time > DATE_SUB(NOW(), INTERVAL 15 MINUTE)";

    @Test
    void mapsSingleStatementCaptureWithPrimaryKeyExactCaseAndFreshDeadline() {
        var configuration = new MybatisConfiguration();
        configuration.addMapper(LocalPaymentMapper.class);
        MappedStatement statement = configuration.getMappedStatement(LocalPaymentMapper.class.getName() + ".captureIfPayable");
        BoundSql bound = statement.getBoundSql(Map.of("userId", USER, "orderId", ID, "amount", AMOUNT));
        String sql = bound.getSql().replaceAll("\\s+", " ").strip();

        assertEquals(EXPECTED_SQL, sql);
        assertFalse(sql.contains("ON DUPLICATE"));
        assertFalse(sql.contains("FOR UPDATE"));
        assertTrue(statement.isFlushCacheRequired());
        assertEquals(List.of(AMOUNT, ID, USER, ID), bindings(configuration, bound));
    }

    @Test
    void executesOnePreparedInsertSelectWithExactParameterOrder() throws SQLException {
        var dataSource = mock(DataSource.class);
        var connection = mock(Connection.class);
        var statement = mock(PreparedStatement.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.getUpdateCount()).thenReturn(1);
        var configuration = new MybatisConfiguration(new Environment("test", new JdbcTransactionFactory(), dataSource));
        configuration.addMapper(LocalPaymentMapper.class);

        try (var session = new MybatisSqlSessionFactoryBuilder().build(configuration).openSession()) {
            var mapper = session.getMapper(LocalPaymentMapper.class);
            assertEquals(1, mapper.captureIfPayable(USER, ID, AMOUNT));
        }

        verify(connection).prepareStatement(LocalPaymentMapper.CAPTURE_IF_PAYABLE
                .replace("#{amount}", "?")
                .replace("#{orderId}", "?")
                .replace("#{userId}", "?"));
        verify(statement).setBigDecimal(1, AMOUNT);
        verify(statement).setString(2, ID);
        verify(statement).setLong(3, USER);
        verify(statement).setString(4, ID);
        verify(statement).execute();
    }

    private static List<Object> bindings(MybatisConfiguration configuration, BoundSql bound) {
        var parameters = configuration.newMetaObject(bound.getParameterObject());
        return bound.getParameterMappings().stream().map(mapping -> {
            String property = mapping.getProperty();
            return bound.hasAdditionalParameter(property) ? bound.getAdditionalParameter(property) : parameters.getValue(property);
        }).toList();
    }
}
