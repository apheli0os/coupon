CREATE TABLE IF NOT EXISTS coupon_stock_operation (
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
