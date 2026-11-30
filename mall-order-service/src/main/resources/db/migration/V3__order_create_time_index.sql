SET @idx_exists = (
    SELECT COUNT(1)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'seckill_order'
      AND INDEX_NAME = 'idx_order_create_time'
);
SET @ddl = IF(
    @idx_exists = 0,
    'ALTER TABLE seckill_order ADD INDEX idx_order_create_time (create_time)',
    'SET @mall_idx_noop = 1'
);
PREPARE mall_idx_stmt FROM @ddl;
EXECUTE mall_idx_stmt;
DEALLOCATE PREPARE mall_idx_stmt;
