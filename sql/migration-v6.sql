USE mall_order;

CREATE TABLE IF NOT EXISTS mall_seckill.seckill_sold_contribution (
    activity_id BIGINT NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    PRIMARY KEY (activity_id, order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DELIMITER $$
DROP PROCEDURE IF EXISTS mall_upgrade_order_events $$
CREATE PROCEDURE mall_upgrade_order_events(IN layout_name VARCHAR(10))
BEGIN
    DECLARE shard_no INT DEFAULT -1;
    DECLARE db_name VARCHAR(64);
    DECLARE tbl_name VARCHAR(64);
    DECLARE qualified_name VARCHAR(160);
    DECLARE source_count INT DEFAULT 0;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        RESIGNAL;
    END;
    IF layout_name IS NULL OR layout_name NOT IN ('single', 'sharded') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Set @mall_order_layout to single or sharded before migration';
    END IF;
    DROP TEMPORARY TABLE IF EXISTS sold_snapshot;
    CREATE TEMPORARY TABLE sold_snapshot LIKE mall_seckill.seckill_sold_contribution;
    WHILE shard_no < 8 DO
        SET db_name = IF(shard_no < 0, 'mall_order', CONCAT('mall_order_', shard_no DIV 4));
        SET tbl_name = IF(shard_no < 0, 'seckill_order', CONCAT('seckill_order_', MOD(shard_no, 4)));
        SET qualified_name = CONCAT('`', db_name, '`.`', tbl_name, '`');
        IF EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=db_name AND TABLE_NAME=tbl_name) THEN
            IF NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=db_name
                           AND TABLE_NAME=tbl_name AND COLUMN_NAME='event_flags') THEN
                SET @ddl = CONCAT('ALTER TABLE ', qualified_name,
                    ' ADD event_flags TINYINT UNSIGNED NOT NULL DEFAULT 0, ADD INDEX idx_pending_events (event_flags,order_id)');
                PREPARE stmt FROM @ddl;
                EXECUTE stmt;
                DEALLOCATE PREPARE stmt;
            END IF;
            IF (layout_name='single' AND shard_no=-1) OR (layout_name='sharded' AND shard_no>=0) THEN
                SET source_count = source_count + 1;
                SET @copy_sql = CONCAT('INSERT INTO sold_snapshot SELECT activity_id, order_id, ',
                    'CASE WHEN status=2 THEN 0 ELSE quantity END FROM ', qualified_name);
                PREPARE stmt FROM @copy_sql;
                EXECUTE stmt;
                DEALLOCATE PREPARE stmt;
            END IF;
        END IF;
        SET shard_no = shard_no + 1;
    END WHILE;
    IF source_count <> IF(layout_name='single', 1, 8) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Authoritative order tables are incomplete';
    END IF;
    IF EXISTS (SELECT 1 FROM sold_snapshot s LEFT JOIN mall_seckill.seckill_activity a ON a.id=s.activity_id
               WHERE a.id IS NULL) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Missing activity for historical order';
    END IF;
    IF EXISTS (SELECT 1 FROM mall_seckill.seckill_sold_contribution c LEFT JOIN sold_snapshot s
               ON s.activity_id=c.activity_id AND s.order_id=c.order_id WHERE s.order_id IS NULL) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Existing contributions are missing in selected order history';
    END IF;
    START TRANSACTION;
    INSERT INTO mall_seckill.seckill_sold_contribution (activity_id, order_id, quantity)
        SELECT activity_id, order_id, quantity FROM sold_snapshot WHERE TRUE
        ON DUPLICATE KEY UPDATE quantity=VALUES(quantity);
    UPDATE mall_seckill.seckill_activity a LEFT JOIN
        (SELECT activity_id, SUM(quantity) AS sold FROM sold_snapshot GROUP BY activity_id) t ON t.activity_id=a.id
        SET a.sold_count=COALESCE(t.sold,0);
    COMMIT;
    DROP TEMPORARY TABLE sold_snapshot;
END $$
DELIMITER ;

CALL mall_upgrade_order_events(@mall_order_layout);
DROP PROCEDURE mall_upgrade_order_events;
