ALTER TABLE seckill_order
    MODIFY COLUMN activity_id BIGINT NULL,
    MODIFY COLUMN pay_time DATETIME(6) NULL,
    ADD COLUMN merchant_id BIGINT NULL AFTER product_code;
