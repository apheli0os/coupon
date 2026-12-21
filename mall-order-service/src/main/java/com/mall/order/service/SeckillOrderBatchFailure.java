package com.mall.order.service;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.UncategorizedSQLException;

import java.sql.SQLException;

public final class SeckillOrderBatchFailure extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int index;

    public SeckillOrderBatchFailure(int index, RuntimeException cause) {
        super(cause.getMessage(), cause);
        this.index = index;
    }

    public int index() {
        return index;
    }

    public static boolean isRecordFailure(Throwable failure) {
        if (failure instanceof DataIntegrityViolationException) {
            return true;
        }
        if (!(failure instanceof UncategorizedSQLException) || !(failure.getCause() instanceof SQLException sql)) {
            return false;
        }
        return "45000".equals(sql.getSQLState()) || "HY000".equals(sql.getSQLState())
                && (sql.getErrorCode() == 1366 || sql.getErrorCode() == 3819);
    }
}
