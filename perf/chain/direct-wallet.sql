ALTER TABLE mall_coupon.coupon_template ADD COLUMN direct_wallet TINYINT NOT NULL DEFAULT 0;
ALTER TABLE mall_coupon.coupon_template ALTER COLUMN direct_wallet SET DEFAULT 1;
ALTER TABLE mall_coupon.user_coupon
    ADD COLUMN request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    ADD UNIQUE KEY uk_wallet_request (template_id, user_id, request_key);
