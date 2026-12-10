USE mall_seckill;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_v8_reconciliation_index $$
CREATE PROCEDURE mall_v8_reconciliation_index(
    IN db_name VARCHAR(64), IN tbl_name VARCHAR(64), IN desired_name VARCHAR(64),
    IN key_columns JSON, IN expected_primary VARCHAR(64), IN validate_table_only BOOLEAN
)
SQL SECURITY INVOKER
BEGIN
    DECLARE bad_name INT;
    DECLARE same_columns INT;
    DECLARE usable_indexes INT;
    DECLARE key_count INT;
    DECLARE primary_tail VARCHAR(64);
    DECLARE qualified_table VARCHAR(133);
    DECLARE error_text VARCHAR(128);
    SET qualified_table = CONCAT(db_name, '.', tbl_name);

    IF validate_table_only THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.tables
                       WHERE table_schema = db_name AND table_name = tbl_name
                         AND table_type = 'BASE TABLE' AND engine = 'InnoDB') THEN
            SET error_text = CONCAT('Missing required InnoDB table: ', qualified_table);
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
        END IF;
    ELSE
        SET key_count = JSON_LENGTH(key_columns);
        SET primary_tail = (
            SELECT MIN(column_name) FROM information_schema.statistics
            WHERE table_schema = db_name AND table_name = tbl_name AND index_name = 'PRIMARY'
            HAVING COUNT(*) = 1 AND MIN(column_name = expected_primary AND sub_part IS NULL AND collation = 'A') = 1
        );
        WITH definitions AS (
            SELECT index_name,
                   COUNT(*) AS key_parts,
                   SUM(COALESCE(column_name = JSON_UNQUOTE(
                       JSON_EXTRACT(key_columns, CONCAT('$[', seq_in_index - 1, ']'))), FALSE)) AS matches_prefix,
                   MAX(COALESCE(seq_in_index = key_count + 1 AND column_name = primary_tail, FALSE)) AS matches_tail,
                   MIN(non_unique = 1 AND is_visible = 'YES' AND index_type = 'BTREE'
                       AND sub_part IS NULL AND COALESCE(collation = 'A', FALSE)) AS usable
            FROM information_schema.statistics
            WHERE table_schema = db_name AND table_name = tbl_name
            GROUP BY index_name
        ), shapes AS (
            SELECT index_name, usable,
                   matches_prefix = key_count AND key_parts = key_count AS exact_shape,
                   matches_prefix = key_count AND (key_parts = key_count
                       OR (key_parts = key_count + 1 AND matches_tail)) AS equivalent_shape
            FROM definitions
        )
        SELECT COUNT(CASE WHEN index_name = desired_name AND NOT (exact_shape AND usable) THEN 1 END),
               COUNT(CASE WHEN equivalent_shape THEN 1 END),
               COUNT(CASE WHEN equivalent_shape AND usable THEN 1 END)
        INTO bad_name, same_columns, usable_indexes
        FROM shapes;

        IF bad_name > 0 THEN
            SET error_text = CONCAT('Unexpected index definition: ', qualified_table, '.', desired_name);
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
        ELSEIF usable_indexes > 1 OR (usable_indexes = 0 AND same_columns > 0) THEN
            SET error_text = CONCAT('Conflicting index definitions: ', qualified_table, '.', desired_name);
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
        ELSEIF usable_indexes = 0 THEN
            SET @mall_v8_reconciliation_ddl = CONCAT(
                'ALTER TABLE ', qualified_table, ' ADD INDEX ', desired_name, ' (',
                REPLACE(REPLACE(REPLACE(key_columns, '[', ''), ']', ''), '"', ''),
                '), ALGORITHM=INPLACE, LOCK=NONE');
            PREPARE mall_v8_reconciliation_stmt FROM @mall_v8_reconciliation_ddl;
            EXECUTE mall_v8_reconciliation_stmt;
            DEALLOCATE PREPARE mall_v8_reconciliation_stmt;
            SET @mall_v8_reconciliation_ddl = NULL;
            SELECT qualified_table AS added_to, desired_name AS added_index;
        END IF;
    END IF;
END $$

DROP PROCEDURE IF EXISTS mall_v8_reconciliation_upgrade $$
CREATE PROCEDURE mall_v8_reconciliation_upgrade(IN chosen_layout TEXT)
SQL SECURITY INVOKER
BEGIN
    DECLARE shard_count INT;
    DECLARE shard_no INT;
    DECLARE validate_table_only BOOLEAN DEFAULT TRUE;
    DECLARE db_suffix VARCHAR(2);
    DECLARE table_suffix VARCHAR(2);

    IF chosen_layout IS NULL OR BINARY chosen_layout NOT IN ('single', 'sharded') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Set @mall_order_layout to single or sharded in the same MySQL session';
    END IF;
    SET shard_count = IF(chosen_layout = 'single', 1, 8);
    REPEAT
        SET shard_no = 0;
        WHILE shard_no < shard_count DO
            SET db_suffix = IF(chosen_layout = 'single', '', CONCAT('_', shard_no DIV 4));
            SET table_suffix = IF(chosen_layout = 'single', '', CONCAT('_', shard_no MOD 4));
            CALL mall_v8_reconciliation_index(CONCAT('mall_order', db_suffix),
                CONCAT('seckill_order', table_suffix), 'idx_cancel_restore_time',
                JSON_ARRAY('status', 'stock_restored', 'create_time'), 'order_id', validate_table_only);
            CALL mall_v8_reconciliation_index(CONCAT('mall_coupon', db_suffix),
                CONCAT('user_coupon', table_suffix), 'idx_template_user',
                JSON_ARRAY('template_id', 'user_id'), 'id', validate_table_only);
            SET shard_no = shard_no + 1;
        END WHILE;
        SET validate_table_only = NOT validate_table_only;
    UNTIL validate_table_only END REPEAT;
END $$

DELIMITER ;

CALL mall_v8_reconciliation_upgrade(@mall_order_layout);
DROP PROCEDURE mall_v8_reconciliation_upgrade;
DROP PROCEDURE mall_v8_reconciliation_index;
