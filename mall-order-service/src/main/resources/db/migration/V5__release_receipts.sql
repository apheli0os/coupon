CREATE TABLE IF NOT EXISTS seckill_release_receipt (
    user_id BIGINT NOT NULL,
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    reason VARCHAR(32) NOT NULL,
    recorded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
