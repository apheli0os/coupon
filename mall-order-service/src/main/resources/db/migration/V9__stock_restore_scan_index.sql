SET @mall_reconciliation_innodb = EXISTS (
    SELECT 1 FROM information_schema.tables
    WHERE table_schema = DATABASE() AND table_name = 'seckill_order'
      AND table_type = 'BASE TABLE' AND engine = 'InnoDB'
);

SET @mall_reconciliation_primary = (
    SELECT MIN(column_name) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'seckill_order' AND index_name = 'PRIMARY'
    HAVING COUNT(*) = 1 AND MIN(column_name = 'order_id' AND sub_part IS NULL AND collation = 'A') = 1
);

WITH definitions AS (
    SELECT index_name,
           COUNT(*) AS key_parts,
           SUM(COALESCE(column_name = CASE seq_in_index WHEN 1 THEN 'status' WHEN 2 THEN 'stock_restored' WHEN 3 THEN 'create_time' END,
                        FALSE)) AS matches_prefix,
           MAX(COALESCE(seq_in_index = 4 AND column_name = @mall_reconciliation_primary, FALSE)) AS matches_tail,
           MIN(non_unique = 1 AND is_visible = 'YES' AND index_type = 'BTREE'
               AND sub_part IS NULL AND COALESCE(collation = 'A', FALSE)) AS usable
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'seckill_order'
    GROUP BY index_name
), shapes AS (
    SELECT index_name, usable,
           matches_prefix = 3 AND key_parts = 3 AS exact_shape,
           matches_prefix = 3 AND (key_parts = 3 OR (key_parts = 4 AND matches_tail)) AS equivalent_shape
    FROM definitions
)
SELECT COUNT(CASE WHEN index_name = 'idx_cancel_restore_time' AND NOT (exact_shape AND usable) THEN 1 END),
       COUNT(CASE WHEN equivalent_shape THEN 1 END),
       COUNT(CASE WHEN equivalent_shape AND usable THEN 1 END)
INTO @mall_reconciliation_bad_name, @mall_reconciliation_same_columns, @mall_reconciliation_usable
FROM shapes;

SET @mall_reconciliation_ddl = CASE
    WHEN NOT @mall_reconciliation_innodb THEN 'SELECT `Missing required InnoDB table: seckill_order`'
    WHEN @mall_reconciliation_bad_name > 0 THEN 'SELECT `Unexpected index definition: idx_cancel_restore_time`'
    WHEN @mall_reconciliation_usable > 1
      OR (@mall_reconciliation_usable = 0 AND @mall_reconciliation_same_columns > 0)
        THEN 'SELECT `Conflicting index definitions: idx_cancel_restore_time`'
    WHEN @mall_reconciliation_usable = 0 THEN
        'ALTER TABLE seckill_order ADD INDEX idx_cancel_restore_time (status, stock_restored, create_time), ALGORITHM=INPLACE, LOCK=NONE'
    ELSE 'DO 0'
END;

PREPARE mall_reconciliation_stmt FROM @mall_reconciliation_ddl;
EXECUTE mall_reconciliation_stmt;
DEALLOCATE PREPARE mall_reconciliation_stmt;
SET @mall_reconciliation_innodb = NULL, @mall_reconciliation_primary = NULL,
    @mall_reconciliation_bad_name = NULL, @mall_reconciliation_same_columns = NULL,
    @mall_reconciliation_usable = NULL, @mall_reconciliation_ddl = NULL;
