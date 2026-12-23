USE mall_seckill;

DELIMITER $$

DROP PROCEDURE IF EXISTS mall_v13_pending_post_status $$
CREATE PROCEDURE mall_v13_pending_post_status(IN chosen_layout TEXT)
SQL SECURITY INVOKER
BEGIN
    DECLARE targets INT;
    DECLARE n INT;
    DECLARE target_schema VARCHAR(64);
    DECLARE target_table VARCHAR(64);
    DECLARE qualified_table VARCHAR(132);
    DECLARE validate_only BOOLEAN DEFAULT TRUE;
    DECLARE col_extra VARCHAR(256);
    DECLARE col_expr TEXT;
    DECLARE normalized_expr TEXT;
    DECLARE col_data_type VARCHAR(64);
    DECLARE status_ok INT;
    DECLARE required_cols_ok INT;
    DECLARE uk_bad INT;
    DECLARE uk_valid INT;
    DECLARE is_upgraded BOOLEAN;
    DECLARE is_legacy BOOLEAN;
    DECLARE error_text VARCHAR(255);

    IF chosen_layout IS NULL OR BINARY chosen_layout NOT IN ('single', 'sharded') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Set @mall_order_layout to single or sharded in the same MySQL session';
    END IF;

    SET targets = IF(chosen_layout = 'single', 1, 8);
    REPEAT
        SET n = 0;
        WHILE n < targets DO
            SET target_schema = IF(targets = 1, 'mall_order', CONCAT('mall_order_', n DIV 4));
            SET target_table = IF(targets = 1, 'seckill_order', CONCAT('seckill_order_', n MOD 4));
            SET qualified_table = CONCAT(target_schema, '.', target_table);

            IF NOT EXISTS (
                SELECT 1
                FROM information_schema.tables t
                WHERE t.table_schema = target_schema
                  AND t.table_name = target_table
                  AND t.table_type = 'BASE TABLE'
                  AND t.engine = 'InnoDB'
            ) THEN
                SET error_text = CONCAT('Expected InnoDB base table: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SELECT COUNT(*)
            INTO status_ok
            FROM information_schema.columns c
            WHERE c.table_schema = target_schema
              AND c.table_name = target_table
              AND c.column_name = 'status'
              AND c.data_type = 'tinyint'
              AND c.is_nullable = 'NO';

            IF status_ok <> 1 THEN
                SET error_text = CONCAT('Expected TINYINT NOT NULL status column: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SELECT COUNT(*)
            INTO required_cols_ok
            FROM information_schema.columns c
            WHERE c.table_schema = target_schema
              AND c.table_name = target_table
              AND c.column_name IN ('activity_id', 'user_id');

            IF required_cols_ok <> 2 THEN
                SET error_text = CONCAT('Missing activity_id or user_id column: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SET col_data_type = NULL;
            SET col_extra = NULL;
            SET col_expr = NULL;
            SELECT c.data_type, c.extra, c.generation_expression
            INTO col_data_type, col_extra, col_expr
            FROM information_schema.columns c
            WHERE c.table_schema = target_schema
              AND c.table_name = target_table
              AND c.column_name = 'active_flag';

            IF col_data_type IS NULL
               OR col_data_type <> 'tinyint'
               OR UPPER(COALESCE(col_extra, '')) NOT LIKE '%STORED GENERATED%' THEN
                SET error_text = CONCAT('Expected TINYINT STORED GENERATED active_flag: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SET normalized_expr = LOWER(TRIM(COALESCE(col_expr, '')));
            SET normalized_expr = REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(normalized_expr, '`', ''), ' ', ''), '\t', ''), '\n', ''), '\r', '');

            SET is_upgraded = normalized_expr IN (
                'casewhen(statusin(0,1,3))then1elsenullend',
                'casewhenstatusin(0,1,3)then1elsenullend',
                '(casewhenstatusin(0,1,3)then1elsenullend)',
                '(casewhen(statusin(0,1,3))then1elsenullend)'
            );
            SET is_legacy = normalized_expr IN (
                'casewhen(statusin(0,1))then1elsenullend',
                'casewhenstatusin(0,1)then1elsenullend',
                '(casewhenstatusin(0,1)then1elsenullend)',
                '(casewhen(statusin(0,1))then1elsenullend)'
            );

            IF NOT is_upgraded AND NOT is_legacy THEN
                SET error_text = CONCAT('Unexpected active_flag expression: ', qualified_table);
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            SELECT COUNT(CASE WHEN LOWER(index_name) = 'uk_activity_user_active'
                                   AND NOT (parts = 3 AND is_unique = 1 AND col1 = 1 AND col2 = 1 AND col3 = 1 AND all_usable = 1)
                              THEN 1 END),
                   COUNT(CASE WHEN LOWER(index_name) = 'uk_activity_user_active'
                                   AND parts = 3 AND is_unique = 1 AND col1 = 1 AND col2 = 1 AND col3 = 1 AND all_usable = 1
                              THEN 1 END)
            INTO uk_bad, uk_valid
            FROM (
                SELECT index_name,
                       COUNT(*) AS parts,
                       MIN(CASE WHEN non_unique = 0 THEN 1 ELSE 0 END) AS is_unique,
                       MAX(CASE WHEN seq_in_index = 1 AND column_name = 'activity_id' THEN 1 ELSE 0 END) AS col1,
                       MAX(CASE WHEN seq_in_index = 2 AND column_name = 'user_id' THEN 1 ELSE 0 END) AS col2,
                       MAX(CASE WHEN seq_in_index = 3 AND column_name = 'active_flag' THEN 1 ELSE 0 END) AS col3,
                       MIN(CASE WHEN is_visible = 'YES' AND index_type = 'BTREE' AND sub_part IS NULL THEN 1 ELSE 0 END) AS all_usable
                FROM information_schema.statistics
                WHERE table_schema = target_schema AND table_name = target_table
                GROUP BY index_name
            ) AS definitions;

            IF uk_bad > 0 OR uk_valid <> 1 THEN
                SET error_text = CONCAT('Unexpected unique index definition: ', qualified_table, '.uk_activity_user_active');
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
            END IF;

            IF validate_only AND is_legacy THEN
                SET @mall_v13_conflicts = 0;
                SET @mall_v13_check_sql = CONCAT(
                    'SELECT EXISTS(SELECT 1 FROM ', qualified_table, ' p JOIN ', qualified_table, ' o',
                    ' ON o.activity_id=p.activity_id AND o.user_id=p.user_id AND o.order_id<>p.order_id',
                    ' WHERE p.status=3 AND o.status IN (0, 1, 3)) INTO @mall_v13_conflicts'
                );
                PREPARE mall_v13_check_stmt FROM @mall_v13_check_sql;
                EXECUTE mall_v13_check_stmt;
                DEALLOCATE PREPARE mall_v13_check_stmt;
                SET @mall_v13_check_sql = NULL;

                IF @mall_v13_conflicts > 0 THEN
                    SET error_text = CONCAT('Conflicting active orders for status IN (0,1,3): ', qualified_table);
                    SET @mall_v13_conflicts = NULL;
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = error_text;
                END IF;
                SET @mall_v13_conflicts = NULL;
            END IF;

            IF NOT validate_only AND is_legacy THEN
                SET @mall_v13_ddl = CONCAT(
                    'ALTER TABLE ', qualified_table,
                    ' MODIFY COLUMN status TINYINT NOT NULL DEFAULT 0 COMMENT ''0=待支付 1=已支付 2=已取消 3=已扣款待入账'',',
                    ' MODIFY COLUMN active_flag TINYINT GENERATED ALWAYS AS (CASE WHEN status IN (0, 1, 3) THEN 1 ELSE NULL END) STORED COMMENT ''有效订单标志'',',
                    ' ALGORITHM=COPY, LOCK=SHARED'
                );
                PREPARE mall_v13_stmt FROM @mall_v13_ddl;
                EXECUTE mall_v13_stmt;
                DEALLOCATE PREPARE mall_v13_stmt;
                SET @mall_v13_ddl = NULL;
                SELECT qualified_table AS upgraded_table, 'active_flag(0,1,3)' AS upgraded_definition;
            END IF;

            SET n = n + 1;
        END WHILE;
        SET validate_only = NOT validate_only;
    UNTIL validate_only END REPEAT;
END $$

DELIMITER ;

CALL mall_v13_pending_post_status(@mall_order_layout);
DROP PROCEDURE mall_v13_pending_post_status;
