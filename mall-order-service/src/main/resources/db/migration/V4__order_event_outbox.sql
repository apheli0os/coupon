SET @event_ddl = IF(EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
    AND TABLE_NAME = 'seckill_order' AND COLUMN_NAME = 'event_flags'), 'DO 0',
    'ALTER TABLE seckill_order ADD event_flags TINYINT UNSIGNED NOT NULL DEFAULT 0, ADD INDEX idx_pending_events (event_flags, order_id)');
PREPARE event_stmt FROM @event_ddl;
EXECUTE event_stmt;
DEALLOCATE PREPARE event_stmt;
