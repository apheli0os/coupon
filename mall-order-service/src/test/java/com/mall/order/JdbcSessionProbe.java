package com.mall.order;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class JdbcSessionProbe {
    private JdbcSessionProbe() { }

    static void verify(String url, String user, String password, boolean local) throws SQLException {
        var config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(1);
        config.setMinimumIdle(1);
        config.setTransactionIsolation("TRANSACTION_REPEATABLE_READ");
        config.addDataSourceProperty("useLocalSessionState", Boolean.toString(local));
        try (var pool = new HikariDataSource(config)) {
            long session;
            try (var write = pool.getConnection(); var statement = write.createStatement()) {
                session = verifyState(write, true, false, Connection.TRANSACTION_REPEATABLE_READ);
                statement.execute("CREATE TEMPORARY TABLE session_probe(id BIGINT PRIMARY KEY) ENGINE=InnoDB");
                write.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                write.setAutoCommit(false);
                assertEquals(session, verifyState(write, false, false, Connection.TRANSACTION_READ_COMMITTED));
                assertEquals(1, statement.executeUpdate("INSERT INTO session_probe VALUES (1)"));
                write.commit();
                assertEquals(1, statement.executeUpdate("INSERT INTO session_probe VALUES (2)"));
            }
            try (var read = pool.getConnection(); var statement = read.createStatement()) {
                assertEquals(session, verifyState(read, true, false, Connection.TRANSACTION_REPEATABLE_READ));
                read.setReadOnly(true);
                assertEquals(session, verifyState(read, true, true, Connection.TRANSACTION_REPEATABLE_READ));
                try (var rows = statement.executeQuery("SELECT id FROM session_probe ORDER BY id")) {
                    assertTrue(rows.next());
                    assertEquals(1L, rows.getLong(1));
                    assertFalse(rows.next());
                }
            }
            try (var next = pool.getConnection(); var statement = next.createStatement()) {
                assertEquals(session, verifyState(next, true, false, Connection.TRANSACTION_REPEATABLE_READ));
                assertEquals(1, statement.executeUpdate("INSERT INTO session_probe VALUES (2)"));
            }
        }
    }

    private static long verifyState(Connection connection, boolean autoCommit, boolean readOnly,
                                    int isolation) throws SQLException {
        assertEquals(autoCommit, connection.getAutoCommit());
        assertEquals(readOnly, connection.isReadOnly());
        assertEquals(isolation, connection.getTransactionIsolation());
        try (var statement = connection.createStatement();
             var row = statement.executeQuery("SELECT CONNECTION_ID(), @@session.autocommit,"
                     + " @@session.transaction_read_only, @@session.transaction_isolation")) {
            assertTrue(row.next());
            assertEquals(autoCommit, row.getBoolean(2));
            assertEquals(readOnly, row.getBoolean(3));
            assertEquals(isolation == Connection.TRANSACTION_REPEATABLE_READ ? "REPEATABLE-READ" : "READ-COMMITTED",
                    row.getString(4));
            return row.getLong(1);
        }
    }
}
