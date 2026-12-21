SET @mall_v8_valid_table = EXISTS (
    SELECT 1 FROM information_schema.tables t
    JOIN information_schema.columns c ON c.table_schema = t.table_schema AND c.table_name = t.table_name
    WHERE t.table_schema = DATABASE() AND t.table_name = 'coupon_settlement'
      AND t.table_type = 'BASE TABLE' AND t.engine = 'InnoDB'
      AND c.column_name = 'template_id' AND c.data_type = 'bigint' AND c.is_nullable = 'NO'
);

SELECT COUNT(CASE WHEN LOWER(index_name) = 'idx_settlement_template'
                       AND NOT (parts = 1 AND ordinary AND usable) THEN 1 END),
       COUNT(CASE WHEN leading_template THEN 1 END),
       COUNT(CASE WHEN usable THEN 1 END)
INTO @mall_v8_bad_name, @mall_v8_leading, @mall_v8_usable
FROM (
    SELECT index_name, COUNT(*) AS parts, MIN(non_unique) AS ordinary,
           MAX(CASE WHEN seq_in_index = 1 AND column_name = 'template_id' THEN 1 ELSE 0 END) AS leading_template,
           MAX(CASE WHEN seq_in_index = 1 AND column_name = 'template_id'
                         AND is_visible = 'YES' AND index_type = 'BTREE' AND sub_part IS NULL
                    THEN 1 ELSE 0 END) AS usable
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'coupon_settlement'
    GROUP BY index_name
) AS definitions;

SET @mall_v8_ddl = CASE
    WHEN NOT @mall_v8_valid_table THEN 'SELECT `Expected InnoDB coupon_settlement with BIGINT NOT NULL template_id`'
    WHEN @mall_v8_bad_name > 0 THEN 'SELECT `Unexpected index definition: idx_settlement_template`'
    WHEN @mall_v8_usable = 0 AND @mall_v8_leading > 0 THEN 'SELECT `No visible template index: coupon_settlement`'
    WHEN @mall_v8_usable > 0 THEN 'DO 0'
    ELSE 'ALTER TABLE coupon_settlement ADD INDEX idx_settlement_template (template_id), ALGORITHM=INPLACE, LOCK=NONE'
END;

PREPARE mall_v8_stmt FROM @mall_v8_ddl;
EXECUTE mall_v8_stmt;
DEALLOCATE PREPARE mall_v8_stmt;
SET @mall_v8_valid_table = NULL, @mall_v8_bad_name = NULL, @mall_v8_leading = NULL,
    @mall_v8_usable = NULL, @mall_v8_ddl = NULL;
