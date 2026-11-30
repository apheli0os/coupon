-- ============================================================
-- 优惠券 + 秒杀平台 初始化脚本
-- MySQL 8.0+ / InnoDB / utf8mb4
-- 每个服务独立 schema，符合微服务「数据私有权」原则
-- ============================================================

CREATE DATABASE IF NOT EXISTS mall_coupon DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS mall_seckill DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS mall_order DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- ----------------------------
-- 优惠券模板
-- ----------------------------
CREATE TABLE IF NOT EXISTS mall_coupon.coupon_template (
    merchant_id     BIGINT          DEFAULT NULL,
    id              BIGINT          NOT NULL COMMENT '雪花ID',
    name            VARCHAR(128)    NOT NULL COMMENT '券名称',
    type            TINYINT         NOT NULL COMMENT '1=满减 2=折扣',
    discount_value  DECIMAL(12,2)   NOT NULL COMMENT '满减金额/折扣率',
    max_discount_amount DECIMAL(12,2) DEFAULT NULL,
    threshold       DECIMAL(12,2)   NOT NULL DEFAULT 0.00 COMMENT '使用门槛',
    target          TINYINT         NOT NULL DEFAULT 0,
    product_code    VARCHAR(64)     DEFAULT NULL,
    total           INT             NOT NULL COMMENT '发行总量',
    received        INT             NOT NULL DEFAULT 0 COMMENT '已领取数量',
    per_user_limit  INT             NOT NULL DEFAULT 1 COMMENT '每人限领',
    valid_days      INT             NOT NULL DEFAULT 30 COMMENT '领取后有效天数',
    start_time      DATETIME        NOT NULL COMMENT '活动开始',
    end_time        DATETIME        NOT NULL COMMENT '活动结束',
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0=草稿 1=进行中 2=已结束',
    create_time     DATETIME        NOT NULL,
    update_time     DATETIME        NOT NULL,
    PRIMARY KEY (id),
    KEY idx_status_time (status, start_time, end_time),
    KEY idx_merchant_status_time (merchant_id, status, create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='优惠券模板';

-- ----------------------------
-- 用户优惠券
-- 不建 (user_id, template_id) 唯一索引：因为 per_user_limit 可能 > 1
-- 限领由 Redis Lua 原子计数 + DB 计数兜底共同保证
-- ----------------------------
CREATE TABLE IF NOT EXISTS mall_coupon.user_coupon (
    merchant_id     BIGINT          DEFAULT NULL,
    id              BIGINT          NOT NULL COMMENT '雪花ID',
    user_id         BIGINT          NOT NULL,
    template_id     BIGINT          NOT NULL,
    coupon_name     VARCHAR(128)    DEFAULT NULL COMMENT '冗余券名，避免跨表查询',
    type            TINYINT         DEFAULT NULL,
    discount_value  DECIMAL(12,2)   DEFAULT NULL,
    max_discount_amount DECIMAL(12,2) DEFAULT NULL,
    threshold       DECIMAL(12,2)   DEFAULT NULL,
    target          TINYINT         NOT NULL DEFAULT 0,
    product_code    VARCHAR(64)     DEFAULT NULL,
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0=未使用 1=已使用 2=已过期',
    order_id        VARCHAR(64)     DEFAULT NULL COMMENT '核销订单号',
    use_time        DATETIME        DEFAULT NULL,
    expire_time     DATETIME        NOT NULL,
    create_time     DATETIME        NOT NULL,
    update_time     DATETIME        NOT NULL,
    PRIMARY KEY (id),
    KEY idx_user_status (user_id, status, create_time),
    KEY idx_user_template (user_id, template_id),
    KEY idx_expire (status, expire_time),
    KEY idx_order_id (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户优惠券';

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_settlement (
    issuer_merchant_id BIGINT DEFAULT NULL,
    order_merchant_id BIGINT DEFAULT NULL,
    refund_id VARCHAR(96) DEFAULT NULL,
    id              BIGINT          NOT NULL,
    user_id         BIGINT          NOT NULL,
    order_id        VARCHAR(64)     NOT NULL,
    user_coupon_id  BIGINT          NOT NULL,
    template_id     BIGINT          NOT NULL,
    status          TINYINT         NOT NULL DEFAULT 0,
    order_amount    DECIMAL(12,2)   NOT NULL,
    discount_amount DECIMAL(12,2)   NOT NULL,
    pay_amount      DECIMAL(12,2)   NOT NULL,
    lock_time       DATETIME        NOT NULL,
    settle_time     DATETIME        DEFAULT NULL,
    create_time     DATETIME        NOT NULL,
    update_time     DATETIME        NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_order_coupon (order_id, user_coupon_id),
    KEY idx_user_order (user_id, order_id),
    KEY idx_status_lock_time (status, lock_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_merchant_account (
    user_id BIGINT NOT NULL,
    merchant_id BIGINT NOT NULL,
    credential_hash CHAR(64) NOT NULL,
    binding_version CHAR(36) NOT NULL,
    PRIMARY KEY (user_id),
    KEY idx_merchant_account (merchant_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_template_audit_log (
    id          BIGINT       NOT NULL,
    template_id BIGINT       NOT NULL,
    operator_id BIGINT       DEFAULT NULL,
    action      VARCHAR(32)  NOT NULL,
    detail      VARCHAR(512) DEFAULT NULL,
    trace_id    VARCHAR(64)  DEFAULT NULL,
    create_time DATETIME     NOT NULL,
    PRIMARY KEY (id),
    KEY idx_template_time (template_id, create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ----------------------------
-- 秒杀活动
-- ----------------------------
CREATE TABLE IF NOT EXISTS mall_seckill.seckill_activity (
    id              BIGINT          NOT NULL COMMENT '雪花ID',
    name            VARCHAR(128)    NOT NULL COMMENT '活动名称',
    product_code    VARCHAR(64)     NOT NULL COMMENT '商品编码',
    product_name    VARCHAR(128)    NOT NULL,
    seckill_price   DECIMAL(12,2)   NOT NULL COMMENT '秒杀价',
    original_price  DECIMAL(12,2)   NOT NULL COMMENT '原价',
    total_stock     INT             NOT NULL COMMENT '秒杀库存',
    sold_count      INT             NOT NULL DEFAULT 0 COMMENT '已售计数（展示用，最终以订单为准）',
    start_time      DATETIME        NOT NULL,
    end_time        DATETIME        NOT NULL,
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0=草稿 1=进行中 2=已结束',
    create_time     DATETIME        NOT NULL,
    update_time     DATETIME        NOT NULL,
    PRIMARY KEY (id),
    KEY idx_status_time (status, start_time, end_time),
    KEY idx_activity_status_id (status, id),
    KEY idx_product (product_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='秒杀活动';

-- ----------------------------
-- 秒杀订单
-- uk_activity_user_active 仅对有效订单（status=0/1）生效，取消单 active_flag=NULL，
-- 既保证 MQ 重复消费幂等，又允许取消/超时关单后用户重新抢购而不触发唯一键死锁。
-- ----------------------------
CREATE TABLE IF NOT EXISTS mall_seckill.seckill_sold_contribution (
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    PRIMARY KEY (activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_seckill.sku_inventory (
    product_code VARCHAR(64) NOT NULL,
    product_name VARCHAR(128) NOT NULL,
    merchant_id BIGINT NULL,
    price DECIMAL(12,2) NOT NULL,
    total_stock INT NOT NULL,
    available INT NOT NULL,
    verified BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (product_code),
    CHECK (available >= 0 AND available <= total_stock),
    CHECK (price > 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_seckill.sku_activity_allocation (
    activity_id BIGINT NOT NULL,
    product_code VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    closed BOOLEAN NOT NULL DEFAULT FALSE,
    legacy_quota BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (activity_id),
    KEY idx_sku_allocation (product_code,closed),
    CHECK (quantity > 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_admission_inventory (
    activity_id BIGINT NOT NULL,
    remaining INT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    cutover_pending BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (activity_id),
    CHECK (remaining >= 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_admission_receipt (
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARBINARY(64) NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    active_user BIGINT GENERATED ALWAYS AS (IF(active AND activity_id <> 0, user_id, NULL)) STORED,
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

CREATE TABLE IF NOT EXISTS mall_order.local_channel_charge (
    user_id BIGINT NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    captured_amount DECIMAL(12,2) NOT NULL,
    captured_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    refunded_at DATETIME(6) DEFAULT NULL,
    next_attempt DATETIME(6) DEFAULT NULL,
    PRIMARY KEY (user_id, order_id),
    KEY idx_channel_delivery (next_attempt, user_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_order.order_payment_ledger (
    user_id BIGINT NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    captured_amount DECIMAL(12,2) NOT NULL,
    paid_at DATETIME(6) DEFAULT NULL,
    refunded_amount DECIMAL(12,2) NOT NULL DEFAULT 0,
    refunded_at DATETIME(6) DEFAULT NULL,
    refund_notify_at DATETIME(6) DEFAULT NULL,
    state VARCHAR(16) NOT NULL,
    reason VARCHAR(24) NOT NULL,
    PRIMARY KEY (user_id, order_id),
    KEY idx_ledger_user_paid (user_id, paid_at),
    KEY idx_refund_notification (refund_notify_at, user_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_order.coupon_experiment (
    experiment_id CHAR(36) NOT NULL PRIMARY KEY,
    allocation_salt CHAR(36) NOT NULL,
    template_id BIGINT NOT NULL,
    enrollment_hours INT NOT NULL,
    purchase_days INT NOT NULL,
    refund_days INT NOT NULL,
    cost_per_purchase DECIMAL(12,2) NOT NULL,
    cost_per_offer DECIMAL(12,2) NOT NULL,
    started_at DATETIME(6) NOT NULL,
    enroll_until DATETIME(6) NOT NULL,
    report_after DATETIME(6) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_order.coupon_experiment_slot (
    slot_id INT NOT NULL PRIMARY KEY,
    active_experiment CHAR(36) NULL
) ENGINE=InnoDB;

INSERT INTO mall_order.coupon_experiment_slot (slot_id) VALUES (1)
ON DUPLICATE KEY UPDATE slot_id = 1;

CREATE TABLE IF NOT EXISTS mall_order.coupon_experiment_member (
    experiment_id CHAR(36) NOT NULL,
    user_id BIGINT NOT NULL,
    treatment TINYINT NOT NULL,
    assigned_at DATETIME(6) NOT NULL,
    enroll_until DATETIME(6) NOT NULL,
    purchase_until DATETIME(6) NOT NULL,
    refund_until DATETIME(6) NOT NULL,
    exposed_at DATETIME(6) NULL,
    PRIMARY KEY (experiment_id, user_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_order.seckill_release_receipt (
    user_id BIGINT NOT NULL,
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    reason VARCHAR(32) NOT NULL,
    recorded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_order.seckill_order (
    order_id        VARCHAR(64)     NOT NULL COMMENT '订单号（雪花ID字符串）',
    user_id         BIGINT          NOT NULL,
    activity_id     BIGINT          DEFAULT NULL,
    product_code    VARCHAR(64)     DEFAULT NULL,
    merchant_id     BIGINT          DEFAULT NULL,
    product_name    VARCHAR(128)    DEFAULT NULL,
    seckill_price   DECIMAL(12,2)   NOT NULL,
    quantity        INT             NOT NULL DEFAULT 1,
    total_amount    DECIMAL(12,2)   NOT NULL,
    coupon_id       BIGINT          DEFAULT NULL,
    discount_amount DECIMAL(12,2)   NOT NULL DEFAULT 0.00,
    pay_amount      DECIMAL(12,2)   DEFAULT NULL,
    stock_bucket    INT             NOT NULL DEFAULT 0 COMMENT '预扣命中的库存桶，超时关单按桶归还',
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0=待支付 1=已支付 2=已取消',
    event_flags     TINYINT UNSIGNED NOT NULL DEFAULT 0,
    KEY idx_pending_events (event_flags, order_id),
    stock_restored  TINYINT         NOT NULL DEFAULT 0 COMMENT '取消后Redis库存是否已归还: 0=未归还 1=已归还',
    active_flag     TINYINT         GENERATED ALWAYS AS (CASE WHEN status IN (0, 1) THEN 1 ELSE NULL END) STORED COMMENT '有效订单标志',
    create_time     DATETIME        NOT NULL,
    pay_time        DATETIME(6)     DEFAULT NULL,
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_activity_user_active (activity_id, user_id, active_flag),
    KEY idx_user (user_id, create_time),
    KEY idx_status_create_time (status, create_time),
    KEY idx_order_create_time (create_time),
    KEY idx_cancel_restore (status, stock_restored)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='秒杀订单';

-- ----------------------------
-- 演示数据（发布时间设为过去，发布接口可重复预热 Redis）
-- ----------------------------
INSERT IGNORE INTO mall_coupon.coupon_template
(id, name, type, discount_value, max_discount_amount, threshold, target, product_code, total, received, per_user_limit, valid_days,
 start_time, end_time, status, create_time, update_time)
VALUES
(1001, '新人满100减20', 1, 20.00, NULL, 100.00, 0, NULL, 1000, 0, 2, 30,
 DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 7 DAY), 0, NOW(), NOW()),
(1002, '全场9折券', 2, 0.90, 200.00, 0.00, 0, NULL, 500, 0, 1, 15,
 DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 7 DAY), 0, NOW(), NOW());

START TRANSACTION;

SET @mall_demo_sku_unused =
    NOT EXISTS (SELECT 1 FROM mall_seckill.sku_inventory WHERE product_code = 'SKU-2026-001')
    AND NOT EXISTS (SELECT 1 FROM mall_seckill.seckill_activity WHERE id = 2001 OR product_code = 'SKU-2026-001')
    AND NOT EXISTS (SELECT 1 FROM mall_seckill.sku_activity_allocation WHERE activity_id = 2001 OR product_code = 'SKU-2026-001');

INSERT IGNORE INTO mall_seckill.seckill_activity
(id, name, product_code, product_name, seckill_price, original_price, total_stock, sold_count,
 start_time, end_time, status, create_time, update_time)
SELECT 2001, 'iPhone 限量秒杀', 'SKU-2026-001', 'iPhone 17 Pro 256G', 5999.00, 8999.00, 100, 0,
       DATE_SUB(NOW(), INTERVAL 1 HOUR), DATE_ADD(NOW(), INTERVAL 7 DAY), 0, NOW(), NOW()
 WHERE @mall_demo_sku_unused;
SET @mall_demo_activity_created = ROW_COUNT();

INSERT INTO mall_seckill.sku_inventory(product_code,product_name,price,total_stock,available,verified)
SELECT product_code,product_name,original_price,total_stock,0,TRUE FROM mall_seckill.seckill_activity
 WHERE id=2001 AND @mall_demo_activity_created=1;
INSERT INTO mall_seckill.sku_activity_allocation(activity_id,product_code,quantity,legacy_quota)
SELECT id,product_code,total_stock,FALSE FROM mall_seckill.seckill_activity
 WHERE id=2001 AND @mall_demo_activity_created=1;
COMMIT;

USE mall_seckill;
DELIMITER $$
CREATE PROCEDURE IF NOT EXISTS mall_stage_seckill_admission_v1(
    IN p_activity BIGINT, IN p_user BIGINT, IN p_request VARBINARY(64),
    IN p_order VARCHAR(64) CHARACTER SET ascii, IN p_code VARCHAR(64), IN p_payload JSON
)
SQL SECURITY INVOKER
MODIFIES SQL DATA
BEGIN
    DECLARE v_reserved, v_verified, v_frozen, v_staged BOOLEAN DEFAULT FALSE;
    DECLARE v_status, v_remaining INT;
    DECLARE v_revision, v_merchant BIGINT;
    DECLARE v_start, v_end DATETIME(6);
    DECLARE v_prior, v_active VARCHAR(64) CHARACTER SET ascii;

    UPDATE seckill_admission_inventory SET remaining=remaining-1,revision=revision+1
    WHERE activity_id=p_activity AND frozen=FALSE AND remaining>0;
    SET v_reserved = ROW_COUNT() = 1;

    SELECT COALESCE(a.status,-1),a.start_time,a.end_time,s.merchant_id,COALESCE(s.verified,FALSE),
           prior_receipt.order_id,current_hold.order_id,COALESCE(i.remaining,0),COALESCE(i.revision,0),COALESCE(i.frozen,TRUE)
    INTO v_status,v_start,v_end,v_merchant,v_verified,v_prior,v_active,v_remaining,v_revision,v_frozen
    FROM (SELECT p_activity AS id) requested
    LEFT JOIN seckill_activity a ON a.id=requested.id
    LEFT JOIN seckill_admission_inventory i ON i.activity_id=requested.id
    LEFT JOIN sku_inventory s ON s.product_code=p_code AND CAST(a.product_code AS BINARY)=CAST(p_code AS BINARY)
    LEFT JOIN seckill_admission_receipt prior_receipt
        ON prior_receipt.activity_id=a.id AND prior_receipt.user_id=p_user AND prior_receipt.request_key=p_request
    LEFT JOIN seckill_admission_receipt current_hold ON current_hold.activity_id=a.id AND current_hold.active_user=p_user;

    IF v_reserved AND v_status=1 AND v_verified AND v_prior IS NULL AND v_active IS NULL THEN
        INSERT INTO seckill_admission_receipt(order_id,activity_id,user_id,request_key,payload,retry_at)
        VALUES(p_order,p_activity,p_user,p_request,
               JSON_SET(p_payload,'$.merchantId',CAST(v_merchant AS CHAR CHARACTER SET utf8mb4)),CURRENT_TIMESTAMP(3));
        SET v_staged = TRUE;
    END IF;

    SELECT v_reserved AS reserved,v_status AS status,v_start AS start_time,v_end AS end_time,v_prior AS previous_order,
           v_active AS active_order,v_remaining AS remaining,v_revision AS revision,v_frozen AS frozen,v_staged AS staged;
END$$
DELIMITER ;
