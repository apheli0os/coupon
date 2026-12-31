ALTER TABLE mall_coupon.coupon_template
    ADD COLUMN redis_issue_epoch VARCHAR(81) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD KEY idx_redis_issue_epoch (redis_issue_epoch, id);
ALTER TABLE mall_coupon.user_coupon
    ADD COLUMN request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD UNIQUE KEY uk_wallet_request (template_id, user_id, request_key);
