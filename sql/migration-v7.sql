USE mall_seckill;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_v7_exec $$
CREATE PROCEDURE mall_v7_exec(IN ddl_text LONGTEXT)
SQL SECURITY INVOKER
BEGIN
    SET @mall_v7_sql = ddl_text;
    PREPARE mall_v7_ddl FROM @mall_v7_sql;
    EXECUTE mall_v7_ddl;
    DEALLOCATE PREPARE mall_v7_ddl;
END $$

DROP PROCEDURE IF EXISTS mall_v7_create_table $$
CREATE PROCEDURE mall_v7_create_table(IN db_name VARCHAR(64), IN tbl_name VARCHAR(64), IN definition LONGTEXT)
SQL SECURITY INVOKER
BEGIN
    CALL mall_v7_exec(CONCAT('CREATE TABLE IF NOT EXISTS `', db_name, '`.`', tbl_name, '` ', definition));
END $$

DROP PROCEDURE IF EXISTS mall_v7_require $$
CREATE PROCEDURE mall_v7_require(IN db_name VARCHAR(64), IN tbl_name VARCHAR(64))
SQL SECURITY INVOKER
BEGIN
    DECLARE error_text VARCHAR(128);
    IF NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=db_name
                   AND table_name=tbl_name AND table_type='BASE TABLE') THEN
        SET error_text = CONCAT('Missing required table: ', db_name, '.', tbl_name);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT=error_text;
    END IF;
END $$

DROP PROCEDURE IF EXISTS mall_v7_column $$
CREATE PROCEDURE mall_v7_column(IN db_name VARCHAR(64), IN tbl_name VARCHAR(64), IN col_name VARCHAR(64), IN definition_txt VARCHAR(128))
SQL SECURITY INVOKER
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=db_name AND table_name=tbl_name AND column_name=col_name) THEN
        CALL mall_v7_exec(CONCAT('ALTER TABLE `', db_name, '`.`', tbl_name, '` ADD COLUMN `', col_name, '` ', definition_txt));
    END IF;
END $$

DROP PROCEDURE IF EXISTS mall_v7_index $$
CREATE PROCEDURE mall_v7_index(IN db_name VARCHAR(64), IN tbl_name VARCHAR(64), IN idx_name VARCHAR(64), IN cols VARCHAR(128))
SQL SECURITY INVOKER
BEGIN
    DECLARE existing_cols VARCHAR(128);
    DECLARE error_text VARCHAR(128);
    SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) INTO existing_cols FROM information_schema.statistics
        WHERE table_schema=db_name AND table_name=tbl_name AND index_name=idx_name;
    IF existing_cols IS NULL THEN
        CALL mall_v7_exec(CONCAT('ALTER TABLE `', db_name, '`.`', tbl_name, '` ADD INDEX `', idx_name, '` (', cols, ')'));
    ELSEIF existing_cols <> cols THEN
        SET error_text = CONCAT('Unexpected index definition: ', db_name, '.', tbl_name, '.', idx_name);
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT=error_text;
    END IF;
END $$

DROP PROCEDURE IF EXISTS mall_v7_upgrade $$
CREATE PROCEDURE mall_v7_upgrade(IN chosen_layout VARCHAR(16))
SQL SECURITY INVOKER
BEGIN
    DECLARE shard_no INT DEFAULT 0;
    DECLARE num_tables INT;
    DECLARE coupon_db VARCHAR(64);
    DECLARE order_db VARCHAR(64);
    DECLARE suffix_name VARCHAR(4);
    DECLARE coupon_table VARCHAR(64);
    DECLARE settlement_table VARCHAR(64);
    DECLARE order_table VARCHAR(64);
    DECLARE original_expression TEXT;
    DECLARE mismatched_activity BIGINT;
    DECLARE error_text VARCHAR(128);
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;

    IF chosen_layout IS NULL OR chosen_layout NOT IN ('single', 'sharded') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Set @mall_order_layout to single or sharded in the same MySQL session';
    END IF;
    SET num_tables = IF(chosen_layout='single', 1, 8);
    CALL mall_v7_require('mall_seckill','seckill_activity');
    CALL mall_v7_require('mall_seckill','seckill_sold_contribution');
    SET coupon_db=IF(chosen_layout='single','mall_coupon','mall_coupon_0');
    CALL mall_v7_require(coupon_db,'coupon_template');
    WHILE shard_no < num_tables DO
        SET coupon_db = IF(chosen_layout='single','mall_coupon',CONCAT('mall_coupon_',shard_no DIV 4));
        SET order_db = IF(chosen_layout='single','mall_order',CONCAT('mall_order_',shard_no DIV 4));
        SET suffix_name = IF(chosen_layout='single','',CONCAT('_',MOD(shard_no,4)));
        CALL mall_v7_require(coupon_db,CONCAT('user_coupon',suffix_name));
        CALL mall_v7_require(coupon_db,CONCAT('coupon_settlement',suffix_name));
        CALL mall_v7_require(order_db,CONCAT('seckill_order',suffix_name));
        SET shard_no=shard_no+1;
    END WHILE;

    SET shard_no=0;
    WHILE shard_no < num_tables DO
        SET coupon_db = IF(chosen_layout='single','mall_coupon',CONCAT('mall_coupon_',shard_no DIV 4));
        SET order_db = IF(chosen_layout='single','mall_order',CONCAT('mall_order_',shard_no DIV 4));
        SET suffix_name = IF(chosen_layout='single','',CONCAT('_',MOD(shard_no,4)));
        SET coupon_table = CONCAT('user_coupon',suffix_name);
        SET settlement_table = CONCAT('coupon_settlement',suffix_name);
        SET order_table = CONCAT('seckill_order',suffix_name);
        CALL mall_v7_column(coupon_db,coupon_table,'merchant_id','BIGINT NULL');
        CALL mall_v7_column(coupon_db,settlement_table,'issuer_merchant_id','BIGINT NULL');
        CALL mall_v7_column(coupon_db,settlement_table,'order_merchant_id','BIGINT NULL');
        CALL mall_v7_column(coupon_db,settlement_table,'refund_id','VARCHAR(96) NULL');
        CALL mall_v7_column(order_db,order_table,'merchant_id','BIGINT NULL');
        CALL mall_v7_column(order_db,order_table,'event_flags','TINYINT UNSIGNED NOT NULL DEFAULT 0');
        CALL mall_v7_index(order_db,order_table,'idx_pending_events','event_flags,order_id');
        CALL mall_v7_index(order_db,order_table,'idx_order_create_time','create_time');
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=order_db AND table_name=order_table
                       AND column_name='activity_id' AND is_nullable='YES' AND data_type='bigint') THEN
            CALL mall_v7_exec(CONCAT('ALTER TABLE `',order_db,'`.`',order_table,'` MODIFY COLUMN activity_id BIGINT NULL'));
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=order_db AND table_name=order_table
                       AND column_name='pay_time' AND datetime_precision=6 AND data_type='datetime' AND is_nullable='YES') THEN
            CALL mall_v7_exec(CONCAT('ALTER TABLE `',order_db,'`.`',order_table,'` MODIFY COLUMN pay_time DATETIME(6) NULL'));
        END IF;
        IF shard_no=0 THEN
            CALL mall_v7_column(coupon_db,'coupon_template','merchant_id','BIGINT NULL');
            CALL mall_v7_index(coupon_db,'coupon_template','idx_merchant_status_time','merchant_id,status,create_time');
            CALL mall_v7_create_table(coupon_db, 'coupon_merchant_account', '(
    user_id BIGINT NOT NULL,
    merchant_id BIGINT NOT NULL,
    credential_hash CHAR(64) NOT NULL,
    binding_version CHAR(36) NOT NULL,
    PRIMARY KEY (user_id),
    KEY idx_merchant_account (merchant_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_create_table(order_db, 'coupon_experiment', '(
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_create_table(order_db, 'coupon_experiment_slot', '(
    slot_id INT NOT NULL PRIMARY KEY,
    active_experiment CHAR(36) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
        END IF;
        IF MOD(shard_no,4)=0 THEN
            CALL mall_v7_create_table(order_db, 'seckill_release_receipt', '(
    user_id BIGINT NOT NULL,
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    reason VARCHAR(32) NOT NULL,
    recorded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_create_table(order_db, 'local_channel_charge', '(
    user_id BIGINT NOT NULL,
    order_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    captured_amount DECIMAL(12,2) NOT NULL,
    captured_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    refunded_at DATETIME(6) DEFAULT NULL,
    next_attempt DATETIME(6) DEFAULT NULL,
    PRIMARY KEY (user_id, order_id),
    KEY idx_channel_delivery (next_attempt, user_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_create_table(order_db, 'order_payment_ledger', '(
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_create_table(order_db, 'coupon_experiment_member', '(
    experiment_id CHAR(36) NOT NULL,
    user_id BIGINT NOT NULL,
    treatment TINYINT NOT NULL,
    assigned_at DATETIME(6) NOT NULL,
    enroll_until DATETIME(6) NOT NULL,
    purchase_until DATETIME(6) NOT NULL,
    refund_until DATETIME(6) NOT NULL,
    exposed_at DATETIME(6) NULL,
    PRIMARY KEY (experiment_id, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
            CALL mall_v7_column(order_db,'order_payment_ledger','refund_notify_at','DATETIME(6) NULL');
            CALL mall_v7_index(order_db,'order_payment_ledger','idx_refund_notification','refund_notify_at,user_id,order_id');
        END IF;
        SET shard_no=shard_no+1;
    END WHILE;

    CALL mall_v7_index('mall_seckill','seckill_activity','idx_activity_status_id','status,id');
    CALL mall_v7_create_table('mall_seckill', 'sku_inventory', '(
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
    CALL mall_v7_create_table('mall_seckill', 'sku_activity_allocation', '(
    activity_id BIGINT NOT NULL,
    product_code VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    closed BOOLEAN NOT NULL DEFAULT FALSE,
    legacy_quota BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (activity_id),
    KEY idx_sku_allocation (product_code,closed),
    CHECK (quantity > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
    CALL mall_v7_create_table('mall_seckill', 'seckill_admission_inventory', '(
    activity_id BIGINT NOT NULL,
    remaining INT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    cutover_pending BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (activity_id),
    CHECK (remaining >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
    CALL mall_v7_create_table('mall_seckill', 'seckill_admission_receipt', '(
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4');
    CALL mall_v7_column('mall_seckill','sku_inventory','merchant_id','BIGINT NULL');
    CALL mall_v7_column('mall_seckill','sku_activity_allocation','legacy_quota','BOOLEAN NOT NULL DEFAULT TRUE');
    CALL mall_v7_column('mall_seckill','seckill_admission_inventory','cutover_pending','BOOLEAN NOT NULL DEFAULT FALSE');
    SELECT generation_expression INTO original_expression FROM information_schema.columns
        WHERE table_schema='mall_seckill' AND table_name='seckill_admission_receipt' AND column_name='active_user';
    IF original_expression IS NULL OR original_expression='' THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Unexpected seckill_admission_receipt.active_user definition';
    ELSEIF original_expression NOT LIKE '%activity_id%' THEN
        ALTER TABLE seckill_admission_receipt DROP INDEX uk_receipt_owner,
            MODIFY COLUMN active_user BIGINT GENERATED ALWAYS AS (IF(active AND activity_id <> 0, user_id, NULL)) STORED,
            ADD UNIQUE KEY uk_receipt_owner (activity_id,active_user);
    END IF;

    START TRANSACTION;
    IF EXISTS (
        SELECT 1
          FROM (
            SELECT product_code COLLATE utf8mb4_unicode_ci AS product_code FROM seckill_activity
            UNION ALL
            SELECT product_code COLLATE utf8mb4_unicode_ci FROM sku_inventory
            UNION ALL
            SELECT product_code COLLATE utf8mb4_unicode_ci FROM sku_activity_allocation
          ) AS product_keys
         GROUP BY product_code COLLATE utf8mb4_unicode_ci
        HAVING COUNT(DISTINCT CAST(product_code AS BINARY)) > 1
    ) THEN
        SIGNAL SQLSTATE '45000'
            SET MESSAGE_TEXT='V7 ambiguous product_code under utf8mb4_unicode_ci; reconcile activity, SKU and quota keys';
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
         WHERE table_schema='mall_seckill' AND table_name='sku_inventory' AND column_name='product_code'
           AND collation_name='utf8mb4_0900_ai_ci'
    ) AND EXISTS (
        SELECT 1
          FROM (
            SELECT product_code COLLATE utf8mb4_0900_ai_ci AS product_code FROM seckill_activity
            UNION ALL
            SELECT product_code COLLATE utf8mb4_0900_ai_ci FROM sku_inventory
          ) AS sku_keys
         GROUP BY product_code COLLATE utf8mb4_0900_ai_ci
        HAVING COUNT(DISTINCT product_code COLLATE utf8mb4_unicode_ci) > 1
    ) THEN
        SIGNAL SQLSTATE '45000'
            SET MESSAGE_TEXT='V7 distinct product_code keys collide on the utf8mb4_0900_ai_ci SKU primary key; reconcile before resuming';
    END IF;
    SELECT MIN(a.id) INTO mismatched_activity
      FROM seckill_activity a
      JOIN sku_activity_allocation r ON r.activity_id=a.id
     WHERE r.product_code COLLATE utf8mb4_unicode_ci <> a.product_code COLLATE utf8mb4_unicode_ci;
    IF mismatched_activity IS NOT NULL THEN
        SET error_text=CONCAT('V7 quota product_code disagrees with activity ',mismatched_activity,'; reconcile its allocation');
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT=error_text;
    END IF;
    IF EXISTS (SELECT 1 FROM seckill_activity a JOIN sku_inventory i
               ON i.product_code COLLATE utf8mb4_unicode_ci = a.product_code COLLATE utf8mb4_unicode_ci
               LEFT JOIN sku_activity_allocation r ON r.activity_id=a.id WHERE r.activity_id IS NULL) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Existing SKU has unaccounted historical activities; reconcile its allocation before resuming';
    END IF;
    INSERT INTO sku_inventory(product_code,product_name,price,total_stock,available,verified)
        SELECT MIN(a.product_code COLLATE utf8mb4_unicode_ci),MAX(a.product_name),MAX(a.original_price),SUM(a.total_stock),0,FALSE
          FROM seckill_activity a
         WHERE NOT EXISTS (SELECT 1 FROM sku_inventory i
                            WHERE i.product_code COLLATE utf8mb4_unicode_ci = a.product_code COLLATE utf8mb4_unicode_ci)
         GROUP BY a.product_code COLLATE utf8mb4_unicode_ci;
    INSERT INTO sku_activity_allocation(activity_id,product_code,quantity,legacy_quota)
        SELECT a.id,a.product_code COLLATE utf8mb4_unicode_ci,a.total_stock,TRUE FROM seckill_activity a
         WHERE NOT EXISTS (SELECT 1 FROM sku_activity_allocation r WHERE r.activity_id=a.id);
    SET order_db=IF(chosen_layout='single','mall_order','mall_order_0');
    CALL mall_v7_exec(CONCAT('INSERT INTO `',order_db,'`.coupon_experiment_slot (slot_id) VALUES (1)',
                             ' ON DUPLICATE KEY UPDATE slot_id=1'));
    COMMIT;
END $$

DELIMITER ;

CALL mall_v7_upgrade(@mall_order_layout);

DROP PROCEDURE mall_v7_upgrade;
DROP PROCEDURE mall_v7_index;
DROP PROCEDURE mall_v7_column;
DROP PROCEDURE mall_v7_require;
DROP PROCEDURE mall_v7_create_table;
DROP PROCEDURE mall_v7_exec;
