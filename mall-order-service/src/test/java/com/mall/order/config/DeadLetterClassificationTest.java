package com.mall.order.config;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeadLetterClassificationTest {
    @Test
    void onlyAnIndexedConstraintOrMysqlSignalIdentifiesAnIsolatableRecord() {
        var duplicate = new DuplicateKeyException("unowned conflict");
        assertFalse(KafkaConfig.recordFailure(duplicate));
        assertTrue(KafkaConfig.recordFailure(new IllegalStateException(new BatchListenerFailedException("bad order", duplicate, 2))));
        var signal = new UncategorizedSQLException("insert", "insert", new SQLException("trigger", "45000", 1644));
        assertTrue(KafkaConfig.recordFailure(new BatchListenerFailedException("bad order", signal, 2)));
        for (int code : new int[] {1366, 3819, 1205, 1213, 1040}) {
            var mysql = new UncategorizedSQLException("insert", "insert", new SQLException("mysql", "HY000", code));
            org.junit.jupiter.api.Assertions.assertEquals(code == 1366 || code == 3819,
                    KafkaConfig.recordFailure(new BatchListenerFailedException("failed", mysql, 2)));
        }
        assertFalse(KafkaConfig.recordFailure(new BatchListenerFailedException("outage",
                new DataAccessResourceFailureException("unavailable"), 2)));
        assertFalse(KafkaConfig.recordFailure(new BatchListenerFailedException("invalid protocol", 1)));
    }
}
