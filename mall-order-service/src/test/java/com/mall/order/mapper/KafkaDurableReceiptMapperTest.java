package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.message.KafkaDurableReceiptView;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.sql.DataSource;
import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetMetaDataImpl;
import javax.sql.rowset.RowSetProvider;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableReceiptMapperTest {

    @ParameterizedTest
    @MethodSource("receipts")
    void bindsEachScopeAndMapsTheJdbcReceipt(KafkaDurableReceiptView expected) throws SQLException {
        var dataSource = mock(DataSource.class);
        var connection = mock(Connection.class);
        var statement = mock(PreparedStatement.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        var resultSet = mock(CachedRowSet.class, delegatesTo(receiptRows(expected)));
        doReturn(false).when(resultSet).isClosed();
        when(statement.getResultSet()).thenReturn(resultSet);

        var configuration = new MybatisConfiguration(new Environment("test", new JdbcTransactionFactory(), dataSource));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(KafkaDurableRecordMapper.class);
        try (var session = new MybatisSqlSessionFactoryBuilder().build(configuration).openSession()) {
            var mapper = session.getMapper(KafkaDurableRecordMapper.class);
            assertEquals(expected, mapper.findReceiptByRequest(71L, 94L, "Snapshot-a"));
        }

        verify(statement).setLong(1, 71L);
        verify(statement).setLong(2, 94L);
        verify(statement).setString(3, "Snapshot-a");
        verify(statement).setLong(4, 71L);
        verify(statement).setLong(5, 94L);
        verify(statement).setString(6, "Snapshot-a");
        verify(statement).execute();
    }

    private static Stream<KafkaDurableReceiptView> receipts() {
        return Stream.of(null,
                new KafkaDurableReceiptView("released", "RELEASED", 9L, 3, 2, 0, 0L, null),
                new KafkaDurableReceiptView("isolated", "QUARANTINED", 8L, 4, 1, null, null, "IDENTITY_CONFLICT"));
    }

    private static CachedRowSet receiptRows(KafkaDurableReceiptView receipt) throws SQLException {
        String[] columns = {"order_id", "state", "admission_epoch", "allocation_slot", "allocation_version",
                "kafka_partition", "kafka_offset", "quarantine_reason"};
        int[] types = {Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.INTEGER, Types.INTEGER,
                Types.INTEGER, Types.BIGINT, Types.VARCHAR};
        var metadata = new RowSetMetaDataImpl();
        metadata.setColumnCount(columns.length);
        for (int i = 0; i < columns.length; i++) {
            metadata.setColumnName(i + 1, columns[i]);
            metadata.setColumnLabel(i + 1, columns[i]);
            metadata.setColumnType(i + 1, types[i]);
        }
        var rows = RowSetProvider.newFactory().createCachedRowSet();
        rows.setMetaData(metadata);
        if (receipt != null) {
            rows.moveToInsertRow();
            rows.updateString(1, receipt.orderId());
            rows.updateString(2, receipt.state());
            rows.updateLong(3, receipt.admissionEpoch());
            rows.updateInt(4, receipt.allocationSlot());
            rows.updateInt(5, receipt.allocationVersion());
            rows.updateObject(6, receipt.partition());
            rows.updateObject(7, receipt.offset());
            rows.updateString(8, receipt.quarantineReason());
            rows.insertRow();
            rows.moveToCurrentRow();
            rows.beforeFirst();
        }
        return rows;
    }
}
