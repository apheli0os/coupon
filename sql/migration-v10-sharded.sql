CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_claim_issue (
    claim_id BIGINT NOT NULL,
    template_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    merchant_id BIGINT NULL,
    request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    user_ordinal BIGINT NOT NULL,
    payload JSON NOT NULL,
    trace_id VARCHAR(64) CHARACTER SET ascii NULL,
    accepted_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    retry_at DATETIME(3) NULL,
    attempts INT NOT NULL DEFAULT 0,
    last_failure VARCHAR(48) CHARACTER SET ascii NULL,
    delivered_at DATETIME(3) NULL,
    PRIMARY KEY (claim_id),
    UNIQUE KEY uk_issue_request (template_id, user_id, request_key),
    UNIQUE KEY uk_issue_ordinal (template_id, user_id, user_ordinal),
    KEY idx_issue_pending (template_id, delivered_at, claim_id),
    KEY idx_issue_recovery (retry_at, claim_id),
    KEY idx_issue_age (delivered_at, accepted_at),
    CHECK (user_ordinal > 0 AND attempts >= 0),
    CHECK ((delivered_at IS NULL AND retry_at IS NOT NULL)
        OR (delivered_at IS NOT NULL AND retry_at IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_stock_operation (
    operation_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    template_id BIGINT NOT NULL,
    request_key VARBINARY(64) NOT NULL,
    operator_id BIGINT NOT NULL,
    operator_role VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    merchant_id BIGINT NULL,
    delta INT NOT NULL,
    before_total INT NOT NULL,
    after_total INT NOT NULL,
    state VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'PENDING',
    retry_at DATETIME(3) NULL DEFAULT CURRENT_TIMESTAMP(3),
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    applied_at DATETIME(3) NULL,
    PRIMARY KEY (operation_id),
    UNIQUE KEY uk_stock_request (template_id,request_key),
    UNIQUE KEY uk_stock_total (template_id,after_total),
    KEY idx_stock_due (state,retry_at,operation_id),
    KEY idx_stock_age (state,created_at),
    CHECK (delta > 0 AND before_total >= 0 AND after_total = before_total + delta),
    CHECK ((operator_role = _ascii'ADMIN' AND merchant_id IS NULL)
        OR (operator_role = _ascii'MERCHANT' AND merchant_id IS NOT NULL)),
    CHECK ((state = _ascii'PENDING' AND retry_at IS NOT NULL AND applied_at IS NULL)
        OR (state = _ascii'APPLIED' AND retry_at IS NULL AND applied_at IS NOT NULL))
) ENGINE=InnoDB;
