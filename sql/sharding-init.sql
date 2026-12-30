-- ============================================================
-- 分库分表初始化脚本（可选，生产 profile 使用）
-- 2 库 × 4 表：user_coupon 与 seckill_order 均按 user_id 错位取模分片（库 (id/4)%2，表 id%4）
-- 执行：mysql -uroot -p < sql/sharding-init.sql
-- ============================================================

CREATE DATABASE IF NOT EXISTS mall_coupon_0 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS mall_coupon_1 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS mall_order_0 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS mall_order_1 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 券模板表数据量小，留在单库 mall_coupon_0，不做分片（seckill_activity 属于 mall_seckill 独立域，不放在订单库）
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_template LIKE mall_coupon.coupon_template;
INSERT IGNORE INTO mall_coupon_0.coupon_template
(id,name,type,discount_value,max_discount_amount,threshold,target,product_code,total,received,per_user_limit,valid_days,
 start_time,end_time,status,create_time,update_time,merchant_id)
SELECT id,name,type,discount_value,max_discount_amount,threshold,target,product_code,total,received,per_user_limit,valid_days,
 start_time,end_time,status,create_time,update_time,merchant_id FROM mall_coupon.coupon_template;
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_merchant_account LIKE mall_coupon.coupon_merchant_account;
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_template_bucket (
    template_id BIGINT NOT NULL,
    bucket_id INT NOT NULL,
    quota INT NOT NULL,
    issued INT NOT NULL DEFAULT 0,
    confirmed INT NOT NULL DEFAULT 0,
    PRIMARY KEY (template_id, bucket_id),
    CHECK (bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0
           AND issued <= quota AND confirmed <= issued)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_template_audit_log LIKE mall_coupon.coupon_template_audit_log;
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_claim_issue LIKE mall_coupon.coupon_claim_issue;
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_credit_notice LIKE mall_coupon.coupon_credit_notice;
CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_stock_operation LIKE mall_coupon.coupon_stock_operation;
CREATE TABLE IF NOT EXISTS mall_order_0.seckill_release_receipt LIKE mall_order.seckill_release_receipt;
CREATE TABLE IF NOT EXISTS mall_order_1.seckill_release_receipt LIKE mall_order.seckill_release_receipt;
CREATE TABLE IF NOT EXISTS mall_order_0.seckill_kafka_durable_record LIKE mall_order.seckill_kafka_durable_record;
CREATE TABLE IF NOT EXISTS mall_order_0.seckill_kafka_durable_quarantine LIKE mall_order.seckill_kafka_durable_quarantine;
CREATE TABLE IF NOT EXISTS mall_order_0.local_channel_charge LIKE mall_order.local_channel_charge;
CREATE TABLE IF NOT EXISTS mall_order_1.local_channel_charge LIKE mall_order.local_channel_charge;
CREATE TABLE IF NOT EXISTS mall_order_0.order_payment_ledger LIKE mall_order.order_payment_ledger;
CREATE TABLE IF NOT EXISTS mall_order_1.order_payment_ledger LIKE mall_order.order_payment_ledger;
CREATE TABLE IF NOT EXISTS mall_order_0.coupon_experiment LIKE mall_order.coupon_experiment;
CREATE TABLE IF NOT EXISTS mall_order_0.coupon_experiment_slot LIKE mall_order.coupon_experiment_slot;
INSERT INTO mall_order_0.coupon_experiment_slot (slot_id) VALUES (1) ON DUPLICATE KEY UPDATE slot_id = 1;
CREATE TABLE IF NOT EXISTS mall_order_0.coupon_experiment_member LIKE mall_order.coupon_experiment_member;
CREATE TABLE IF NOT EXISTS mall_order_1.coupon_experiment_member LIKE mall_order.coupon_experiment_member;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_order.mall_create_sharding_tables $$
CREATE PROCEDURE mall_order.mall_create_sharding_tables()
BEGIN
    DECLARE i INT DEFAULT 0;
    WHILE i < 4 DO
        SET @s1 = CONCAT('CREATE TABLE IF NOT EXISTS mall_coupon_0.user_coupon_', i, ' LIKE mall_coupon.user_coupon');
        SET @s2 = CONCAT('CREATE TABLE IF NOT EXISTS mall_coupon_1.user_coupon_', i, ' LIKE mall_coupon.user_coupon');
        SET @s3 = CONCAT('CREATE TABLE IF NOT EXISTS mall_coupon_0.coupon_settlement_', i, ' LIKE mall_coupon.coupon_settlement');
        SET @s4 = CONCAT('CREATE TABLE IF NOT EXISTS mall_coupon_1.coupon_settlement_', i, ' LIKE mall_coupon.coupon_settlement');
        SET @s5 = CONCAT('CREATE TABLE IF NOT EXISTS mall_order_0.seckill_order_', i, ' LIKE mall_order.seckill_order');
        SET @s6 = CONCAT('CREATE TABLE IF NOT EXISTS mall_order_1.seckill_order_', i, ' LIKE mall_order.seckill_order');
        PREPARE st1 FROM @s1; EXECUTE st1; DEALLOCATE PREPARE st1;
        PREPARE st2 FROM @s2; EXECUTE st2; DEALLOCATE PREPARE st2;
        PREPARE st3 FROM @s3; EXECUTE st3; DEALLOCATE PREPARE st3;
        PREPARE st4 FROM @s4; EXECUTE st4; DEALLOCATE PREPARE st4;
        PREPARE st5 FROM @s5; EXECUTE st5; DEALLOCATE PREPARE st5;
        PREPARE st6 FROM @s6; EXECUTE st6; DEALLOCATE PREPARE st6;
        SET i = i + 1;
    END WHILE;
END $$

DELIMITER ;

CALL mall_order.mall_create_sharding_tables();
DROP PROCEDURE mall_order.mall_create_sharding_tables;
