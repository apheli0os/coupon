SET @mall_empty_order_table = NOT EXISTS (SELECT 1 FROM seckill_order LIMIT 1);
SET @mall_legacy_active_flag = EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'seckill_order' AND column_name = 'active_flag'
      AND data_type = 'tinyint' AND extra LIKE '%STORED GENERATED%'
      AND REPLACE(REPLACE(LOWER(generation_expression), '`', ''), ' ', '') IN (
          'casewhenstatusin(0,1)then1elsenullend',
          '(casewhenstatusin(0,1)then1elsenullend)',
          'casewhen(statusin(0,1))then1elsenullend',
          '(casewhen(statusin(0,1))then1elsenullend)'
      )
);
SET @mall_order_bootstrap = IF(@mall_empty_order_table AND @mall_legacy_active_flag,
    'ALTER TABLE seckill_order MODIFY COLUMN active_flag TINYINT GENERATED ALWAYS AS (CASE WHEN status IN (0, 1, 3) THEN 1 ELSE NULL END) STORED COMMENT ''有效订单标志'', ALGORITHM=COPY, LOCK=SHARED',
    'DO 0');
PREPARE mall_order_bootstrap_stmt FROM @mall_order_bootstrap;
EXECUTE mall_order_bootstrap_stmt;
DEALLOCATE PREPARE mall_order_bootstrap_stmt;
SET @mall_empty_order_table = NULL, @mall_legacy_active_flag = NULL, @mall_order_bootstrap = NULL;
