CREATE TABLE IF NOT EXISTS local_channel_charge (
    user_id BIGINT NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    captured_amount DECIMAL(12,2) NOT NULL,
    captured_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    refunded_at DATETIME(6) DEFAULT NULL,
    next_attempt DATETIME(6) DEFAULT NULL,
    PRIMARY KEY (user_id, order_id),
    KEY idx_channel_delivery (next_attempt, user_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS order_payment_ledger (
    user_id BIGINT NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    captured_amount DECIMAL(12,2) NOT NULL,
    paid_at DATETIME(6) DEFAULT NULL,
    refunded_amount DECIMAL(12,2) NOT NULL DEFAULT 0,
    refunded_at DATETIME(6) DEFAULT NULL,
    refund_notify_at DATETIME(6) DEFAULT NULL,
    state VARCHAR(16) NOT NULL,
    reason VARCHAR(24) NOT NULL,
    PRIMARY KEY (user_id, order_id),
    KEY idx_ledger_user_paid (user_id, paid_at),
    KEY idx_refund_notification (refund_notify_at, user_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
