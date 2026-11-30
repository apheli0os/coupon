CREATE TABLE IF NOT EXISTS seckill_admission_inventory (
    activity_id BIGINT NOT NULL,
    remaining INT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (activity_id),
    CHECK (remaining >= 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS seckill_admission_receipt (
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARBINARY(64) NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    active_user BIGINT GENERATED ALWAYS AS (IF(active, user_id, NULL)) STORED,
    payload JSON NOT NULL,
    retry_at DATETIME(3) NULL,
    accepted_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    delivery_pending BOOLEAN GENERATED ALWAYS AS (retry_at IS NOT NULL) VIRTUAL,
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_receipt_request (activity_id, user_id, request_key),
    UNIQUE KEY uk_receipt_owner (activity_id, active_user),
    KEY idx_admission_dispatch (retry_at, order_id),
    KEY idx_admission_pending_since (delivery_pending, accepted_at),
    KEY idx_admission_audit (activity_id, active)
) ENGINE=InnoDB;
