CREATE TABLE IF NOT EXISTS mall_seckill.seckill_legacy_request (
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARBINARY(64) NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    archived_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (activity_id, user_id, request_key)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_admission_isolation (
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    dlq_partition INT NOT NULL,
    dlq_offset BIGINT NOT NULL,
    observed_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (order_id),
    KEY idx_isolation_observed (observed_at)
) ENGINE=InnoDB;
