CREATE TABLE IF NOT EXISTS coupon_claim_issue (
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
