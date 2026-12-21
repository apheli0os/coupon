USE mall_seckill;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_v12_settlement_index $$
CREATE PROCEDURE mall_v12_settlement_index(IN chosen_layout TEXT)
SQL SECURITY INVOKER
BEGIN
    DECLARE targets INT;
    DECLARE n INT;
    DECLARE target_schema VARCHAR(64);
    DECLARE target_table VARCHAR(64);
    DECLARE qualified_table VARCHAR(132);
    DECLARE validate_only BOOLEAN DEFAULT TRUE;
    DECLARE bad_name INT;
    DECLARE leading_keys INT;
    DECLARE usable_keys INT;
    DECLARE error_text VARCHAR(128);

    IF chosen_layout IS NULL OR BINARY chosen_layout NOT IN ('single', 'sharded') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Set @mall_order_layout to single or sharded in the same MySQL session';
    END IF;
    SET targets = IF(chosen_layout = 'single', 1, 8);
    REPEAT
        SET n = 0;
        WHILE n < targets DO
            SET target_schema = IF(targets = 1, 'mall_coupon', CONCAT('mall_coupon_', n DIV 4));
            SET target_table = IF(targets = 1, 'coupon_settlement', CONCAT('coupon_settlement_', n MOD 4));
            SET qualified_table = CONCAT(target_schema, '.', target_table);

            IF NOT EXISTS (
                SELECT 1 FROM information_schema.tables t
                JOIN information_schema.columns c ON c.table_schema = t.table_schema AND c.table_name = t.table_name
                WHERE t.table_schema = target_schema AND t.table_name = target_table
                  AND t.table_type = 'BASE TABLE' AND t.engine = 'InnoDB'
                  AND c.column_name = 'template_id' AND c.data_type = 'bigint' AND c.is_nullable = 'NO'
            ) THEN
                SET error_text = CONCAT('Expected InnoDB settlement with BIGINT NOT NULL template_id: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SELECT COUNT(CASE WHEN LOWER(index_name) = 'idx_settlement_template'
                                   AND NOT (parts = 1 AND ordinary AND usable) THEN 1 END),
                   COUNT(CASE WHEN leading_template THEN 1 END),
                   COUNT(CASE WHEN usable THEN 1 END)
            INTO bad_name, leading_keys, usable_keys
            FROM (
                SELECT index_name, COUNT(*) AS parts, MIN(non_unique) AS ordinary,
                       MAX(CASE WHEN seq_in_index = 1 AND column_name = 'template_id' THEN 1 ELSE 0 END) AS leading_template,
                       MAX(CASE WHEN seq_in_index = 1 AND column_name = 'template_id'
                                     AND is_visible = 'YES' AND index_type = 'BTREE' AND sub_part IS NULL
                                THEN 1 ELSE 0 END) AS usable
                FROM information_schema.statistics
                WHERE table_schema = target_schema AND table_name = target_table
                GROUP BY index_name
            ) AS definitions;

            IF bad_name > 0 THEN
                SET error_text = CONCAT('Unexpected index definition: ', qualified_table, '.idx_settlement_template');
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            ELSEIF usable_keys = 0 AND leading_keys > 0 THEN
                SET error_text = CONCAT('No visible template index: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            ELSEIF NOT validate_only AND usable_keys = 0 THEN
                SET @mall_v12_ddl = CONCAT('ALTER TABLE ', qualified_table,
                    ' ADD INDEX idx_settlement_template (template_id), ALGORITHM=INPLACE, LOCK=NONE');
                PREPARE mall_v12_stmt FROM @mall_v12_ddl;
                EXECUTE mall_v12_stmt;
                DEALLOCATE PREPARE mall_v12_stmt;
                SET @mall_v12_ddl = NULL;
                SELECT qualified_table AS added_to, 'idx_settlement_template' AS added_index;
            END IF;
            SET n = n + 1;
        END WHILE;
        SET validate_only = NOT validate_only;
    UNTIL validate_only END REPEAT;
END $$

DELIMITER ;

CALL mall_v12_settlement_index(@mall_order_layout);
DROP PROCEDURE mall_v12_settlement_index;
