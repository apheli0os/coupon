CREATE TABLE coupon_merchant_account (
    user_id BIGINT NOT NULL,
    merchant_id BIGINT NOT NULL,
    credential_hash CHAR(64) NOT NULL,
    binding_version CHAR(36) NOT NULL,
    PRIMARY KEY (user_id),
    KEY idx_merchant_account (merchant_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE coupon_template
    ADD COLUMN merchant_id BIGINT NULL,
    ADD KEY idx_merchant_status_time (merchant_id, status, create_time);

ALTER TABLE user_coupon ADD COLUMN merchant_id BIGINT NULL;

ALTER TABLE coupon_settlement
    ADD COLUMN issuer_merchant_id BIGINT NULL,
    ADD COLUMN order_merchant_id BIGINT NULL,
    ADD COLUMN refund_id VARCHAR(96) NULL;
