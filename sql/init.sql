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
    KEY idx_template_user (template_id, user_id),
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
    KEY idx_settlement_template (template_id),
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

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_template_bucket (
    template_id BIGINT NOT NULL,
    bucket_id INT NOT NULL,
    quota INT NOT NULL,
    issued INT NOT NULL DEFAULT 0,
    confirmed INT NOT NULL DEFAULT 0,
    PRIMARY KEY (template_id, bucket_id),
    CHECK (bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0
           AND issued <= quota AND confirmed <= issued)
) ENGINE=InnoDB;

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

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_claim_issue (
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
    credited_event_due_at DATETIME(3) NULL,
    credited_event_sent_at DATETIME(3) NULL,
    credited_event_lease_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
    credited_event_attempts INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (claim_id),
    UNIQUE KEY uk_issue_request (template_id, user_id, request_key),
    UNIQUE KEY uk_issue_ordinal (template_id, user_id, user_ordinal),
    KEY idx_issue_pending (template_id, delivered_at, claim_id),
    KEY idx_issue_recovery (retry_at, claim_id),
    KEY idx_issue_age (delivered_at, accepted_at),
    KEY idx_issue_credited_due (credited_event_due_at, claim_id),
    CHECK (user_ordinal > 0 AND attempts >= 0),
    CHECK ((delivered_at IS NULL AND retry_at IS NOT NULL)
        OR (delivered_at IS NOT NULL AND retry_at IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_credit_notice (
    claim_id BIGINT NOT NULL PRIMARY KEY,
    user_id BIGINT NOT NULL,
    template_id BIGINT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_credit_notice_user (user_id, claim_id),
    KEY idx_credit_notice_template (template_id, claim_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_coupon.coupon_stock_operation (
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

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_legacy_request (
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARBINARY(64) NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    archived_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (activity_id, user_id, request_key)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_admission_isolation (
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    dlq_partition INT NOT NULL,
    dlq_offset BIGINT NOT NULL,
    observed_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (order_id),
    KEY idx_isolation_observed (observed_at)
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

CREATE TABLE IF NOT EXISTS mall_order.seckill_kafka_durable_record (
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    admission_epoch BIGINT NOT NULL,
    allocation_slot INT NOT NULL,
    allocation_version INT NOT NULL,
    allocation_seq BIGINT NOT NULL DEFAULT 1,
    stock_bucket INT NOT NULL DEFAULT 0,
    allocation_sig CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    state VARCHAR(16) CHARACTER SET ascii NOT NULL,
    active_user BIGINT GENERATED ALWAYS AS (IF(state = _ascii'CREATED', user_id, NULL)) STORED,
    active_slot INT GENERATED ALWAYS AS (IF(state = _ascii'CREATED', allocation_slot, NULL)) STORED,
    kafka_partition INT NULL,
    kafka_offset BIGINT NULL,
    quarantine_reason VARCHAR(64) CHARACTER SET ascii NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_kd_request (activity_id, user_id, request_key),
    UNIQUE KEY uk_kd_slot_version (activity_id, admission_epoch, allocation_slot, allocation_version),
    UNIQUE KEY uk_kd_active_buyer (activity_id, active_user),
    UNIQUE KEY uk_kd_active_slot (activity_id, active_slot),
    KEY idx_kd_activity_state (activity_id, state),
    KEY idx_kd_activity_seq (activity_id, allocation_seq),
    CHECK (admission_epoch >= 1 AND allocation_slot >= 1 AND allocation_version >= 1 AND allocation_seq >= 1),
    CHECK (state IN (_ascii'CREATED', _ascii'RELEASED', _ascii'QUARANTINED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mall_order.seckill_kafka_durable_quarantine (
    id BIGINT NOT NULL AUTO_INCREMENT,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    request_key VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    admission_epoch BIGINT NOT NULL,
    allocation_slot INT NOT NULL,
    allocation_version INT NOT NULL,
    allocation_seq BIGINT NOT NULL DEFAULT 1,
    stock_bucket INT NOT NULL DEFAULT 0,
    allocation_sig CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    quarantine_reason VARCHAR(64) CHARACTER SET ascii NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_kd_quarantine_coord (kafka_partition, kafka_offset),
    KEY idx_kd_quarantine_activity (activity_id, created_at),
    KEY idx_kd_quarantine_order (order_id),
    KEY idx_kd_quarantine_request (activity_id, user_id, request_key),
    CHECK (kafka_partition >= 0 AND kafka_offset >= 0)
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
    status          TINYINT         NOT NULL DEFAULT 0 COMMENT '0=待支付 1=已支付 2=已取消 3=已扣款待入账',
    event_flags     TINYINT UNSIGNED NOT NULL DEFAULT 0,
    KEY idx_pending_events (event_flags, order_id),
    stock_restored  TINYINT         NOT NULL DEFAULT 0 COMMENT '取消后Redis库存是否已归还: 0=未归还 1=已归还',
    active_flag     TINYINT         GENERATED ALWAYS AS (CASE WHEN status IN (0, 1, 3) THEN 1 ELSE NULL END) STORED COMMENT '有效订单标志',
    create_time     DATETIME        NOT NULL,
    pay_time        DATETIME(6)     DEFAULT NULL,
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_activity_user_active (activity_id, user_id, active_flag),
    KEY idx_user (user_id, create_time),
    KEY idx_status_create_time (status, create_time),
    KEY idx_order_create_time (create_time),
    KEY idx_cancel_restore (status, stock_restored),
    KEY idx_cancel_restore_time (status, stock_restored, create_time)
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
